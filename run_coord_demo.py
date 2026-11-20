"""Automated demo + test run for Milestone 4 (coordination). Starts real node processes,
performs every required action and prints PASS/FAIL. Node logs appear in this terminal,
in logs/nodeN.log and in logs/coord/ (merge them with order_events.py).

Usage:
    python run_coord_demo.py                     # all scenarios
    python run_coord_demo.py --scenario normal   # clocks, election, mutex, ordering
    python run_coord_demo.py --scenario failover # leader crash, re-election, crash during a lock queue, rejoin
    python run_coord_demo.py --scenario unsafe   # same bids WITHOUT mutual exclusion -> conflicts
"""

import argparse
import shutil
import subprocess
import sys
import threading
import time

from coord_client import call
from order_events import load_events, check_message_order, EVENT_DIR
import shared_resource

IDS = [1, 2, 3, 4]
procs = {}
failures = []


def start(nid, unsafe=False):
    cmd = [sys.executable, "coord_node.py", str(nid)]
    if unsafe:
        cmd.append("--no-mutex")
    procs[nid] = subprocess.Popen(cmd, stdin=subprocess.DEVNULL)
    for _ in range(50):
        try:
            call(nid, {"type": "CLIENT_STATUS"}, timeout=1)
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"node{nid} did not start")


def kill(nid):
    procs[nid].kill()
    procs[nid].wait()


def stop_all():
    for p in procs.values():
        if p.poll() is None:
            p.kill()
    for p in procs.values():
        p.wait()
    procs.clear()


def status(nid):
    return call(nid, {"type": "CLIENT_STATUS"})


def leaders(ids):
    return {n: status(n)["leader"] for n in ids}


def wait_for_leader(ids, expected, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        if all(v == expected for v in leaders(ids).values()):
            return True
        time.sleep(0.3)
    return False


def concurrent_bids(ids, count, increment=10):
    """Every node in `ids` bids at the same moment. Returns {node: results}."""
    out = {}

    def run(n):
        try:
            out[n] = call(n, {"type": "CLIENT_BID", "count": count, "increment": increment})["results"]
        except OSError as err:
            out[n] = f"error: {err}"

    threads = [threading.Thread(target=run, args=(n,)) for n in ids]
    for t in threads:
        t.start()
    return threads, out


def step(title):
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}", flush=True)
    time.sleep(0.3)


def check(label, condition):
    print(f"   [{'PASS' if condition else 'FAIL'}] {label}", flush=True)
    if not condition:
        failures.append(label)


def fresh():
    shutil.rmtree(EVENT_DIR, ignore_errors=True)
    shared_resource.reset()


def check_resource(expected_price, label):
    price = shared_resource.read()["price"]
    entries, bad = shared_resource.check_access_log()
    check(f"{label}: final price {price} == expected {expected_price} (no lost update)", price == expected_price)
    check(f"{label}: {entries} critical-section entries, no overlap / CONFLICT in access.log", not bad)


def print_ordered(words, last=24):
    evs = [e for e in load_events() if any(w in e["text"] for w in words)][-last:]
    print("   --- merged history, ordered by (Lamport time, node id) ---")
    for e in evs:
        print(f"   L={e['L']:>4}  node{e['node']}  {e['text'][:110]}")


# ---------------------------------------------------------------------------- scenarios
def scenario_normal():
    fresh()
    step("1. Nodes start; each runs a BULLY ELECTION when it starts")
    for n in IDS:
        start(n)
    check("all nodes agree: leader = node4 (highest id)", wait_for_leader(IDS, 4))

    step("2. Logical clocks: every node keeps one; messages carry ts")
    clocks = {n: status(n)["clock"] for n in IDS}
    print(f"   clocks now: {clocks}")
    check("every node has a running Lamport clock (> 0)", all(c > 0 for c in clocks.values()))

    step("3. MUTUAL EXCLUSION: all 4 nodes bid on the shared item at the same time (3 bids of +10 each)")
    threads, out = concurrent_bids(IDS, count=3)
    for t in threads:
        t.join()
    check("all 12 bids completed", all(isinstance(r, list) and len(r) == 3 and all(x["status"] == "ok" for x in r)
                                       for r in out.values()))
    check_resource(100 + 12 * 10, "with mutex")
    print_ordered(["GRANT decision", "ENTER critical", "EXIT critical"], last=12)

    step("4. EVENT ORDERING: every message's receive is after its send in Lamport time")
    checked, bad = check_message_order(load_events())
    check(f"{checked} messages checked, L(send) < L(receive) for all", checked > 0 and not bad)


def scenario_failover():
    fresh()
    step("5. Start 4 nodes, leader = node4")
    for n in IDS:
        start(n)
    check("leader = node4", wait_for_leader(IDS, 4))

    step("6. LEADER FAILURE: node4 (leader and lock coordinator) crashes")
    kill(4)
    check("node1-3 detect it and elect node3", wait_for_leader([1, 2, 3], 3))
    print_ordered(["LEADER FAILURE", "ELECTION", "LEADER is now", "RECOVERY"], last=14)

    step("7. Mutex works under the new coordinator (node1, node2 bid concurrently)")
    threads, out = concurrent_bids([1, 2], count=2)
    for t in threads:
        t.join()
    check_resource(100 + 4 * 10, "after re-election")

    step("8. COORDINATOR CRASH WHILE NODES WAIT FOR THE LOCK: node1, node2 bid; node3 (leader) is killed mid-way")
    before = shared_resource.read()["price"]
    threads, out = concurrent_bids([1, 2], count=3)
    time.sleep(0.8)                             # node3 is now holding a queue of requests
    print(f"   coordinator state just before the crash: {status(3)['coordinator']}")
    kill(3)
    for t in threads:
        t.join()
    check("node2 becomes leader", wait_for_leader([1, 2], 2))
    check("all 6 bids still completed",
          all(isinstance(r, list) and all(x["status"] == "ok" for x in r) for r in out.values()))
    check_resource(before + 6 * 10, "across the coordinator crash")
    print_ordered(["LEADER FAILURE", "ELECTION WON", "RECOVERY", "REQUEST", "LOCK GRANTED"], last=14)

    step("9. REJOIN: node4 restarts and bullies its way back to leader")
    start(4)
    check("node1, node2, node4 agree: leader = node4", wait_for_leader([1, 2, 4], 4))
    threads, out = concurrent_bids([1, 2, 4], count=1)
    for t in threads:
        t.join()
    check_resource(before + 9 * 10, "after rejoin")
    checked, bad = check_message_order(load_events())
    check(f"{checked} messages checked across all failures, L(send) < L(receive)", not bad)


def scenario_unsafe():
    fresh()
    step("10. UNSAFE MODE (for comparison): the same concurrent bids WITHOUT mutual exclusion")
    for n in IDS:
        start(n, unsafe=True)
    wait_for_leader(IDS, 4)
    threads, out = concurrent_bids(IDS, count=3)
    for t in threads:
        t.join()
    price = shared_resource.read()["price"]
    entries, bad = shared_resource.check_access_log()
    print(f"   expected price 220, got {price}; {len(bad)} overlap(s)/conflict(s) in access.log")
    for b in bad[:5]:
        print(f"     {b}")
    check("without the mutex conflicting updates happen (lost updates / overlaps)", price < 220 and bad)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["normal", "failover", "unsafe", "all"], default="all")
    args = parser.parse_args()
    order = ["normal", "failover", "unsafe"] if args.scenario == "all" else [args.scenario]
    try:
        for s in order:
            globals()[f"scenario_{s}"]()
            stop_all()
            time.sleep(0.5)
    finally:
        stop_all()
    print("\n" + ("ALL CHECKS PASSED" if not failures else f"FAILED: {failures}"))
    sys.exit(1 if failures else 0)
