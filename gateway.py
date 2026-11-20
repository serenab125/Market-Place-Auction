"""Gateway: takes requests from the client, forwards them to the Auction Service."""

import logging
import socket

from messages import (setup_logging, send_message, receive_message,
                      HOST, GATEWAY_PORT, AUCTION_PORT)

setup_logging("GATEWAY")

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, GATEWAY_PORT))
server.listen()
logging.info(f"Listening on port {GATEWAY_PORT}")

while True:
    connection, _ = server.accept()
    request = receive_message(connection.makefile("rb"))
    logging.info(f"Received from client: {request}")

    # Forward the request to the Auction Service
    auction = socket.create_connection((HOST, AUCTION_PORT))
    logging.info(f"Forwarding to auction service: {request}")
    send_message(auction, request)
    response = receive_message(auction.makefile("rb"))
    auction.close()
    logging.info(f"Received from auction service: {response}")

    logging.info(f"Sending to client: {response}")
    send_message(connection, response)
    connection.close()
