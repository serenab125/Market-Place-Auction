"""Communication layer of the auction system (Milestone 2), used by every other file.

Contains
  * the message format: one JSON object per line over TCP (marshal / unmarshal),
  * request(): one short request-reply connection,
  * timestamped logging,
  * the PUBLISH-SUBSCRIBE broker, the subscriber, and publish() for publishers.

Usage:
    python messaging.py broker                    # pub-sub broker on port 5003
    python messaging.py subscriber [name]         # prints bid / sale notifications
"""

import json
import logging
import os
import socket
import sys
import threading

HOST = "127.0.0.1"          # not "localhost": on Windows that name tries IPv6 first, costing ~2 s per connection
BROKER_PORT = 5003


# ---------------------------------------------------------------------------- logging
def setup_logging(name, log_file=None):
    """Every log line gets a timestamp and the name of the process (terminal + optional file)."""
    fmt = f"%(asctime)s [{name}] %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt)
    if log_file:
        os.makedirs("logs", exist_ok=True)
        handler = logging.FileHandler(os.path.join("logs", log_file))
        handler.setFormatter(logging.Formatter(fmt))
        logging.getLogger().addHandler(handler)


# ---------------------------------------------------------------------------- message format
def marshal(message):
    """dict -> JSON string -> bytes (a newline marks the end of a message)."""
    data = (json.dumps(message) + "\n").encode()
    logging.info(f"MARSHAL   {message}  ->  {data}")
    return data


def unmarshal(data):
    """bytes -> JSON string -> dict."""
    message = json.loads(data.decode())
    logging.info(f"UNMARSHAL {data}  ->  {message}")
    return message


def send_message(sock, message):
    sock.sendall(marshal(message))


def receive_message(reader):
    """Read one newline-terminated message (reader = sock.makefile('rb')). None = connection closed."""
    line = reader.readline()
    if not line:
        return None
    return unmarshal(line)


def listen(port):
    """Open a listening socket. On Windows the port is EXCLUSIVE: a second copy of a service
    cannot silently share a port with one that is still running (it fails with an error)."""
    server = socket.socket()
    if os.name == "nt":
        server.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    else:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, port))
    server.listen()
    return server


def shutdown_soon():
    """Used by the SHUTDOWN message: answer first, then exit the process."""
    threading.Timer(0.2, os._exit, args=(0,)).start()


def request(port, message, expect_reply=False, timeout=2.0):
    """One short TCP connection: send one JSON line, optionally read one JSON line back.
    Raises OSError if the other process is unreachable or answers garbage."""
    with socket.create_connection((HOST, port), timeout=timeout) as sock:
        sock.sendall((json.dumps(message) + "\n").encode())
        if not expect_reply:
            return None
        line = sock.makefile("rb").readline()
        if not line:
            raise OSError("connection closed without a reply")
        try:
            return json.loads(line.decode())
        except ValueError as err:
            raise OSError(f"bad reply: {err}")


# ---------------------------------------------------------------------------- publish-subscribe
def publish(topic, event):
    """Publisher side: send an event to the broker, which forwards it to every subscriber."""
    message = {"type": "publish", "topic": topic, "event": event}
    try:
        with socket.create_connection((HOST, BROKER_PORT), timeout=2) as broker:
            logging.info(f"PUBLISH to topic '{topic}': {event}")
            send_message(broker, message)
            ack = receive_message(broker.makefile("rb"))
            logging.info(f"Broker ack: {ack}")
            return ack
    except OSError:
        logging.warning("Broker not reachable, event not published")
        return None


def run_broker():
    setup_logging("BROKER", "broker.log")
    subscribers = {}          # topic -> list of (name, connection)
    lock = threading.Lock()

    def handle(connection):
        reader = connection.makefile("rb")
        try:
            while True:
                message = receive_message(reader)
                if message is None:
                    break
                if message["type"] == "shutdown":
                    logging.info("SHUTDOWN requested")
                    send_message(connection, {"type": "ack", "status": "bye"})
                    shutdown_soon()
                elif message["type"] == "subscribe":
                    with lock:
                        subscribers.setdefault(message["topic"], []).append((message["subscriber"], connection))
                    logging.info(f"{message['subscriber']} subscribed to '{message['topic']}'")
                    send_message(connection, {"type": "ack", "status": "subscribed", "topic": message["topic"]})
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
                    send_message(connection, {"type": "ack", "status": "published", "delivered": delivered})
        except (OSError, ValueError) as error:
            logging.warning(f"Connection error: {error}")
        finally:
            with lock:
                for topic in subscribers:
                    subscribers[topic] = [s for s in subscribers[topic] if s[1] is not connection]
            connection.close()

    server = listen(BROKER_PORT)
    logging.info(f"Broker listening on port {BROKER_PORT}")
    while True:
        connection, _ = server.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()


def run_subscriber(name):
    setup_logging(f"SUBSCRIBER {name}", f"{name}.log")
    broker = socket.create_connection((HOST, BROKER_PORT))
    reader = broker.makefile("rb")
    send_message(broker, {"type": "subscribe", "topic": "bids", "subscriber": name})
    logging.info(f"Subscribe ack: {receive_message(reader)}")
    logging.info("Waiting for events...")
    while True:
        message = receive_message(reader)
        if message is None:
            logging.info("Broker closed the connection")
            break
        event = message["event"]
        if event.get("event") == "sold":
            logging.info(f"NOTIFICATION: {event['item']} SOLD to {event['bidder']} for ${event['price']}")
        else:
            logging.info(f"NOTIFICATION: {event['bidder']} is the new high bidder on "
                         f"{event['item']} at ${event['price']}")


if __name__ == "__main__":
    role = sys.argv[1] if len(sys.argv) > 1 else ""
    if role == "broker":
        run_broker()
    elif role == "subscriber":
        run_subscriber(sys.argv[2] if len(sys.argv) > 2 else "subscriber1")
    else:
        print(__doc__)
