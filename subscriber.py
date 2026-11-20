"""Subscriber: subscribes to the 'bids' topic and prints every event it receives.
Usage: python subscriber.py [name]   (run several in separate terminals)"""

import logging
import socket
import sys

from messages import setup_logging, send_message, receive_message, HOST, BROKER_PORT

name = sys.argv[1] if len(sys.argv) > 1 else "subscriber1"
setup_logging(f"SUBSCRIBER {name}")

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
    logging.info(f"NOTIFICATION: {event['bidder']} is the new high bidder on "
                 f"{event['item']} at ${event['price']}")
