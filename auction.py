"""Auction: stores one item and decides if a bid is high enough."""

import json
import logging
import socket

logging.basicConfig(level=logging.INFO, format="%(asctime)s [AUCTION] %(message)s")

item = {"name": "Vintage Guitar", "price": 100}

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("localhost", 5002))
server.listen()
logging.info("Listening on port 5002")

while True:
    connection, _ = server.accept()
    request = json.loads(connection.recv(1024).decode())
    logging.info(f"Received: {request}")

    if request["amount"] > item["price"]:
        item["price"] = request["amount"]
        response = {"status": "accepted", "item": item["name"], "price": item["price"]}
    else:
        response = {"status": "rejected", "item": item["name"], "price": item["price"]}

    logging.info(f"Sending: {response}")
    connection.sendall(json.dumps(response).encode())
    connection.close()