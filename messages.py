"""Shared helpers: ports, JSON marshalling, timestamped logging, publish, and group multicast."""

import json
import logging
import socket

HOST = "localhost"
GATEWAY_PORT = 5001
AUCTION_PORT = 5002
BROKER_PORT = 5003

# Group of nodes (replicas) that receive group messages: (name, port)
GROUP_NAME = "auction-replicas"
GROUP_MEMBERS = [("node1", 6001), ("node2", 6002), ("node3", 6003)]


def setup_logging(name):
    """Every log line gets a timestamp and the name of the process."""
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{name}] %(message)s")


def marshal(message):
    """dict -> JSON string -> bytes (newline marks the end of a message)."""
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
    """Read one newline-terminated message. reader = sock.makefile('rb').
    Returns None if the connection was closed."""
    line = reader.readline()
    if not line:
        return None
    return unmarshal(line)


def publish(topic, event):
    """Publisher side of pub-sub: send an event to the broker."""
    message = {"type": "publish", "topic": topic, "event": event}
    try:
        with socket.create_connection((HOST, BROKER_PORT), timeout=2) as broker:
            logging.info(f"Publishing to topic '{topic}': {event}")
            send_message(broker, message)
            ack = receive_message(broker.makefile("rb"))
            logging.info(f"Broker ack: {ack}")
            return ack
    except OSError:
        logging.warning("Broker not reachable, event not published")
        return None


def multicast(sender, payload):
    """Group communication: send one message to every member of the group
    and collect an acknowledgement from each."""
    message = {"type": "group_message", "group": GROUP_NAME,
               "sender": sender, "payload": payload}
    acks = []
    for name, port in GROUP_MEMBERS:
        try:
            with socket.create_connection((HOST, port), timeout=2) as node:
                logging.info(f"Group message to {name} (port {port}): {payload}")
                send_message(node, message)
                acks.append(receive_message(node.makefile("rb")))
        except OSError:
            logging.warning(f"Group member {name} (port {port}) not reachable")
    logging.info(f"Group delivery complete: {len(acks)}/{len(GROUP_MEMBERS)} members acknowledged")
    return acks
