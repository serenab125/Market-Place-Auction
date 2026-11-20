"""The shared resource for Milestone 4: one auction item stored in a file that every
coordination node reads and writes (shared/auction_item.json).

A bid is a read-modify-write:  read price -> work for a while -> write price + increment.
If two nodes do this at the same time, one update is lost ("lost update"). The file also
has an `in_use_by` field, so a node that enters while another node is still inside
detects the overlap and records a CONFLICT in shared/access.log.

Usage:
    python shared_resource.py reset     # start price 100, clear the access log
    python shared_resource.py show      # print the item and check the access log
"""

import json
import os
import sys
import time

SHARED_DIR = "shared"
ITEM_FILE = os.path.join(SHARED_DIR, "auction_item.json")
ACCESS_LOG = os.path.join(SHARED_DIR, "access.log")
START_PRICE = 100


def _retry(action, attempts=100):
    """Files are touched by several processes; on Windows os.replace / open can fail
    briefly while another process has the file open. Retry for a short while."""
    for i in range(attempts):
        try:
            return action()
        except (PermissionError, FileNotFoundError, json.JSONDecodeError):
            if i == attempts - 1:
                raise
            time.sleep(0.01)


def _read():
    def action():
        with open(ITEM_FILE) as f:
            return json.load(f)
    return _retry(action)


def _write(data):
    tmp = f"{ITEM_FILE}.{os.getpid()}.tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    _retry(lambda: os.replace(tmp, ITEM_FILE))      # atomic: readers never see half a file


def _access(line):
    with open(ACCESS_LOG, "a") as f:
        f.write(f"{time.strftime('%H:%M:%S')}.{int(time.time() * 1000) % 1000:03d} {line}\n")


def reset(item="Vintage Guitar", price=START_PRICE):
    os.makedirs(SHARED_DIR, exist_ok=True)
    _write({"item": item, "price": price, "in_use_by": None, "history": []})
    open(ACCESS_LOG, "w").close()


def read():
    if not os.path.exists(ITEM_FILE):
        reset()
    return _read()


def raise_bid(node, increment, hold_time, lamport):
    """Critical section. Returns (old_price, new_price, conflicting_node_or_None)."""
    data = read()
    conflict = data.get("in_use_by")
    if conflict:
        _access(f"CONFLICT {node} entered while {conflict} was still inside")
    data["in_use_by"] = node
    _write(data)
    _access(f"ENTER {node} L={lamport} price={data['price']}")

    old = data["price"]
    time.sleep(hold_time)                     # the "work": widens the window for a race
    data["price"] = old + increment
    data["history"].append({"bidder": node, "price": data["price"], "lamport": lamport})
    data["in_use_by"] = None
    _write(data)
    _access(f"EXIT  {node} price {old} -> {data['price']}")
    return old, data["price"], conflict


def check_access_log():
    """Return (entries, violations). A violation is an ENTER while another node is inside,
    or a CONFLICT line. With mutual exclusion there must be none."""
    if not os.path.exists(ACCESS_LOG):
        return 0, []
    inside, entries, violations = set(), 0, []
    with open(ACCESS_LOG) as f:
        for line in f:
            parts = line.split()
            if len(parts) < 3:
                continue
            kind, node = parts[1], parts[2]
            if kind == "CONFLICT":
                violations.append(line.strip())
            elif kind == "ENTER":
                entries += 1
                if inside:
                    violations.append(f"{line.strip()}   (inside already: {sorted(inside)})")
                inside.add(node)
            elif kind == "EXIT":
                inside.discard(node)
    return entries, violations


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "show"
    if cmd == "reset":
        reset()
        print(f"Reset {ITEM_FILE} (price {START_PRICE}) and cleared {ACCESS_LOG}")
    else:
        print(json.dumps(read(), indent=2))
        n, bad = check_access_log()
        print(f"\n{n} critical-section entries in {ACCESS_LOG}, {len(bad)} violation(s)")
        for b in bad:
            print("  ", b)
