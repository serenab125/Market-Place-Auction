"""Broker: publish-subscribe. Subscribers register for a topic; when a publisher
sends an event on that topic, the broker forwards it to every subscriber."""

import logging
import socket
import threading

from messages import setup_logging, send_message, receive_message, HOST, BROKER_PORT

setup_logging("BROKER")

subscribers = {}          # topic -> list of (name, connection)
lock = threading.Lock()


def handle(connection):
    reader = connection.makefile("rb")
    try:
        while True:
            message = receive_message(reader)
            if message is None:
                break

            if message["type"] == "subscribe":
                with lock:
                    subscribers.setdefault(message["topic"], []).append(
                        (message["subscriber"], connection))
                logging.info(f"{message['subscriber']} subscribed to '{message['topic']}'")
                send_message(connection, {"type": "ack", "status": "subscribed",
                                          "topic": message["topic"]})

            elif message["type"] == "publish":
                topic = message["topic"]
                event = {"type": "event", "topic": topic, "event": message["event"]}
                delivered = 0
                with lock:
                    for name, sub in list(subscribers.get(topic, [])):
                        try:
                            logging.info(f"Delivering to {name}: {event}")
                            send_message(sub, event)
                            delivered += 1
                        except OSError:
                            subscribers[topic].remove((name, sub))
                logging.info(f"Event on '{topic}' delivered to {delivered} subscriber(s)")
                send_message(connection, {"type": "ack", "status": "published",
                                          "delivered": delivered})
    except (OSError, ValueError) as error:
        logging.warning(f"Connection error: {error}")
    finally:
        with lock:
            for topic in subscribers:
                subscribers[topic] = [s for s in subscribers[topic] if s[1] is not connection]
        connection.close()


server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, BROKER_PORT))
server.listen()
logging.info(f"Listening on port {BROKER_PORT}")

while True:
    connection, _ = server.accept()
    threading.Thread(target=handle, args=(connection,), daemon=True).start()
