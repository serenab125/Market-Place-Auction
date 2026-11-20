"""Auction: stores one item, decides if a bid is high enough, then publishes an
event (pub-sub) and notifies the replica group (group communication) on accepted bids."""

import logging
import socket

from messages import (setup_logging, send_message, receive_message,
                      publish, multicast, HOST, AUCTION_PORT)

setup_logging("AUCTION")

item = {"name": "Vintage Guitar", "price": 100}

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, AUCTION_PORT))
server.listen()
logging.info(f"Listening on port {AUCTION_PORT}")

while True:
    connection, _ = server.accept()
    request = receive_message(connection.makefile("rb"))
    logging.info(f"Received: {request}")

    if request["amount"] > item["price"]:
        item["price"] = request["amount"]
        response = {"status": "accepted", "item": item["name"], "price": item["price"]}
        accepted = True
    else:
        response = {"status": "rejected", "item": item["name"], "price": item["price"]}
        accepted = False

    logging.info(f"Sending: {response}")
    send_message(connection, response)
    connection.close()

    if accepted:
        event = {"event": "new_high_bid", "item": item["name"],
                 "price": item["price"], "bidder": request["bidder"]}
        publish("bids", event)                                   # pub-sub
        multicast("auction", {"action": "price_update",          # group communication
                              "item": item["name"], "price": item["price"]})
