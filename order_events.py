"""Merge the event logs of all coordination nodes into ONE history ordered by Lamport time.

Events are sorted by (Lamport timestamp, node id). This is a total order that respects
causality: if event a happened-before event b, then L(a) < L(b), so a is printed first.
The script also checks every message: its RECV must have a larger timestamp than its SEND.

Usage:
    python order_events.py                    # full ordered history
    python order_events.py --grep ENTER EXIT  # only lines containing one of these words
    python order_events.py --last 40
    python order_events.py --check            # only run the send/receive check
"""

import argparse
import glob
import json
import os

EVENT_DIR = os.path.join("logs", "coord")


def load_events(directory=EVENT_DIR):
    events = []
    for path in glob.glob(os.path.join(directory, "*.jsonl")):
        with open(path) as f:
            for line in f:
                try:
                    events.append(json.loads(line))
                except ValueError:
                    pass
    events.sort(key=lambda e: (e["L"], e["node"]))
    return events


def check_message_order(events):
    """For every message: L(send) < L(receive). Returns (checked, violations)."""
    sends = {e["mid"]: e for e in events if e["kind"] == "send" and e.get("mid")}
    checked, bad = 0, []
    for e in events:
        if e["kind"] == "recv" and e.get("mid") in sends:
            checked += 1
            s = sends[e["mid"]]
            if not s["L"] < e["L"]:
                bad.append(f"{e['mid']}: send L={s['L']} at node{s['node']}, receive L={e['L']} at node{e['node']}")
    return checked, bad


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--grep", nargs="*", help="only show events containing one of these words")
    parser.add_argument("--last", type=int, help="only show the last N events")
    parser.add_argument("--check", action="store_true", help="only check send/receive ordering")
    a = parser.parse_args()

    events = load_events()
    if not a.check:
        shown = [e for e in events if not a.grep or any(w in e["text"] for w in a.grep)]
        if a.last:
            shown = shown[-a.last:]
        for e in shown:
            print(f"L={e['L']:>4}  node{e['node']}  {e['text']}")
    checked, bad = check_message_order(events)
    print(f"\nMessage ordering check: {checked} messages, {len(bad)} violation(s) of L(send) < L(receive)")
    for b in bad:
        print("  ", b)


if __name__ == "__main__":
    main()
