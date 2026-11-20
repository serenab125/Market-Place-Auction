"""Client: sends one bid to the Gateway and prints the response.
Usage: python client.py [amount] [bidder]"""

import logging
import socket
import sys

from messages import setup_logging, send_message, receive_message, HOST, GATEWAY_PORT

setup_logging("CLIENT")

amount = int(sys.argv[1]) if len(sys.argv) > 1 else 150
bidder = sys.argv[2] if len(sys.argv) > 2 else "alice"
request = {"bidder": bidder, "amount": amount}

gateway = socket.create_connection((HOST, GATEWAY_PORT))
logging.info(f"Sending: {request}")
send_message(gateway, request)

response = receive_message(gateway.makefile("rb"))
logging.info(f"Received: {response}")
gateway.close()
