"""Control client for a running peer. Talks to one peer over TCP, like client.py in Milestone 2.

Usage:
    python p2p_client.py [--port 7001] status
    python p2p_client.py [--port 7001] lookup <query> [--ttl N]
    python p2p_client.py [--port 7001] bid <item_id> <amount> [bidder]
    python p2p_client.py [--port 7001] add <item_id> <name> <price>
    python p2p_client.py [--port 7001] leave
"""

import argparse
import json
import sys

from peer import request


def call(port, message, timeout=15):
    return request(port, message, expect_reply=True, timeout=timeout)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=7001, help="port of the peer to talk to")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    p = sub.add_parser("lookup"); p.add_argument("query"); p.add_argument("--ttl", type=int)
    p = sub.add_parser("bid"); p.add_argument("item_id"); p.add_argument("amount", type=int); p.add_argument("bidder", nargs="?", default="alice")
    p = sub.add_parser("add"); p.add_argument("item_id"); p.add_argument("name"); p.add_argument("price", type=int)
    sub.add_parser("leave")
    a = parser.parse_args()

    if a.cmd == "status":
        msg = {"type": "CLIENT_STATUS"}
    elif a.cmd == "lookup":
        msg = {"type": "CLIENT_LOOKUP", "query": a.query}
        if a.ttl is not None:
            msg["ttl"] = a.ttl
    elif a.cmd == "bid":
        msg = {"type": "CLIENT_BID", "item_id": a.item_id, "amount": a.amount, "bidder": a.bidder}
    elif a.cmd == "add":
        msg = {"type": "CLIENT_ADD", "item_id": a.item_id, "name": a.name, "price": a.price}
    else:
        msg = {"type": "CLIENT_LEAVE"}

    try:
        print(json.dumps(call(a.port, msg), indent=2))
    except OSError as err:
        print(f"Could not reach a peer on port {a.port}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    main()
