"""Gateway: takes requests from the client, forwards them to the Auction Service."""

import json
import logging
import socket

logging.basicConfig(level=logging.INFO, format="%(asctime)s [GATEWAY] %(message)s")

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("localhost", 5001))
server.listen()
logging.info("Listening on port 5001")

while True:
    connection, _ = server.accept()
    request = json.loads(connection.recv(1024).decode())
    logging.info(f"Received from client: {request}")

    # Forward the request to the Auction Service
    auction = socket.create_connection(("localhost", 5002))
    logging.info(f"Forwarding to auction service: {request}")
    auction.sendall(json.dumps(request).encode())
    response = json.loads(auction.recv(1024).decode())
    auction.close()
    logging.info(f"Received from auction service: {response}")

    logging.info(f"Sending to client: {response}")
    connection.sendall(json.dumps(response).encode())
    connection.close()