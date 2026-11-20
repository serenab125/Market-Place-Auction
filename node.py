"""Group node: one member of the 'auction-replicas' group. Receives group messages,
keeps its own copy of the current price, and acknowledges each message.
Usage: python node.py <name> <port>   e.g. python node.py node1 6001"""

import logging
import socket
import sys

from messages import setup_logging, send_message, receive_message, HOST

name = sys.argv[1] if len(sys.argv) > 1 else "node1"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 6001
setup_logging(name.upper())

replica = {"item": "Vintage Guitar", "price": 100}

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, port))
server.listen()
logging.info(f"Group member listening on port {port}")

while True:
    connection, _ = server.accept()
    message = receive_message(connection.makefile("rb"))
    logging.info(f"Group message from {message['sender']}: {message['payload']}")

    payload = message["payload"]
    if payload.get("action") == "price_update":
        replica["price"] = payload["price"]
        logging.info(f"Local replica updated: {replica}")

    send_message(connection, {"status": "received", "node": name})
    connection.close()
