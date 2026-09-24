## Online Auction – Milestone 1 Skeleton

Three processes that talk over TCP sockets using JSON messages.

    Client -> Gateway (port 5001) -> Auction (port 5002)

Each process logs every message it sends and receives.

### Required software
Python 3, no dependencies.

### Start each service (use a separate terminal for each)
    python auction.py
    python gateway.py

### Run the demo
    python client.py        # bids 150 by default -> accepted
    python client.py 120    # bids 120 -> rejected (too low)