"""Control client for a running coordination node (Milestone 4).

Usage:
    python coord_client.py --node 1 status
    python coord_client.py --node 2 bid [--count 3] [--increment 10]
    python coord_client.py --node 1 election
    python coord_client.py --node 4 crash
    python coord_client.py resource          # show the shared item + check the access log
"""

import argparse
import json
import sys

from coord_node import request, port_of
import shared_resource


def call(node_id, message, timeout=120):
    return request(port_of(node_id), message, expect_reply=True, timeout=timeout)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--node", type=int, default=1, help="id of the node to talk to")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    p = sub.add_parser("bid")
    p.add_argument("--count", type=int, default=1)
    p.add_argument("--increment", type=int, default=10)
    sub.add_parser("election")
    sub.add_parser("crash")
    sub.add_parser("resource")
    a = parser.parse_args()

    if a.cmd == "resource":
        print(json.dumps(shared_resource.read(), indent=2))
        n, bad = shared_resource.check_access_log()
        print(f"\n{n} critical-section entries, {len(bad)} violation(s)")
        for b in bad:
            print("  ", b)
        return

    msg = {"status": {"type": "CLIENT_STATUS"},
           "bid": {"type": "CLIENT_BID", "count": getattr(a, "count", 1), "increment": getattr(a, "increment", 10)},
           "election": {"type": "CLIENT_ELECTION"},
           "crash": {"type": "CLIENT_CRASH"}}[a.cmd]
    try:
        print(json.dumps(call(a.node, msg), indent=2))
    except OSError as err:
        print(f"Could not reach node{a.node} on port {port_of(a.node)}: {err}")
        sys.exit(1)


if __name__ == "__main__":
    main()
