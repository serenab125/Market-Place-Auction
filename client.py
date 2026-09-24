"""Client: sends one bid to the Gateway and prints the response."""

import json
import logging
import socket
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s [CLIENT] %(message)s")

amount = int(sys.argv[1]) if len(sys.argv) > 1 else 150
request = {"bidder": "alice", "amount": amount}

gateway = socket.create_connection(("localhost", 5001))
logging.info(f"Sending: {request}")
gateway.sendall(json.dumps(request).encode())

response = json.loads(gateway.recv(1024).decode())
logging.info(f"Received: {response}")
gateway.close()