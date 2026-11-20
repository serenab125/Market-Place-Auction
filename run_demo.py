"""Automated demo + test run for Milestone 3. Starts real peer processes, performs every
required action and checks the result. Peer logs appear in this terminal and in logs/.

Usage:
    python run_demo.py                  # both scenarios
    python run_demo.py --scenario mesh  # 4-peer mesh: join, lookup, leave, crash, bid
    python run_demo.py --scenario chain # chain: multi-hop lookup, TTL, overlay repair
"""

import argparse
import subprocess
import sys
import time

from p2p_client import call

PORTS = {"peer1": 7001, "peer2": 7002, "peer3": 7003, "peer4": 7004}
procs = {}
failures = []


def start(name, join=None, max_neighbors=None):
    cmd = [sys.executable, "peer.py", name, str(PORTS[name])]
    if join:
        cmd += ["--join", str(PORTS[join])]
    if max_neighbors:
        cmd += ["--max-neighbors", str(max_neighbors)]
    procs[name] = subprocess.Popen(cmd, stdin=subprocess.DEVNULL)
    for _ in range(50):                      # wait until the peer answers
        try:
            call(PORTS[name], {"type": "CLIENT_STATUS"}, timeout=1)
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"{name} did not start")


def status(name):
    return call(PORTS[name], {"type": "CLIENT_STATUS"})


def lookup(name, query, ttl=None):
    msg = {"type": "CLIENT_LOOKUP", "query": query}
    if ttl is not None:
        msg["ttl"] = ttl
    return call(PORTS[name], msg)["results"]


def step(title):
    print(f"\n{'=' * 70}\n{title}\n{'=' * 70}", flush=True)
    time.sleep(0.3)


def check(label, condition):
    print(f"   [{'PASS' if condition else 'FAIL'}] {label}", flush=True)
    if not condition:
        failures.append(label)


def stop_all():
    for p in procs.values():
        if p.poll() is None:
            p.terminate()
    for p in procs.values():
        p.wait()
    procs.clear()


def scenario_mesh():
    step("1. Peers starting: peer1, peer2, peer3 (peer2 and peer3 join through peer1)")
    start("peer1")
    start("peer2", join="peer1")
    start("peer3", join="peer1")
    time.sleep(0.5)
    check("peer1 has neighbors peer2, peer3", status("peer1")["neighbors"] == ["peer2", "peer3"])

    step("2. A peer joining: peer4 joins through peer2 -> four-node mesh")
    start("peer4", join="peer2")
    time.sleep(0.5)
    for n in PORTS:
        others = sorted(set(PORTS) - {n})
        check(f"{n} neighbors == {others}", status(n)["neighbors"] == others)

    step("3. Lookup by item id routed through the overlay: peer1 looks up item-301 (hosted by peer3)")
    r = lookup("peer1", "item-301")
    check("item-301 found at peer3", len(r) == 1 and r[0]["owner"] == "peer3")
    check("route is peer1 -> ... -> peer3", r[0]["path"][0] == "peer1" and r[0]["path"][-1] == "peer3")

    step("4. Lookup by keyword: peer2 looks up 'vintage' (peer1 and peer4 each host one)")
    r = lookup("peer2", "vintage")
    check("found at peer1 and peer4", sorted(x["owner"] for x in r) == ["peer1", "peer4"])

    step("5. Lookup of something nobody hosts -> timeout")
    check("no results", lookup("peer1", "spaceship") == [])

    step("6. Bid on a discovered item: peer2 bids on item-101 (hosted by peer1)")
    bid = call(PORTS["peer2"], {"type": "CLIENT_BID", "item_id": "item-101", "amount": 150, "bidder": "alice"})
    check("bid 150 accepted", bid["status"] == "accepted" and bid["price"] == 150)
    bid = call(PORTS["peer2"], {"type": "CLIENT_BID", "item_id": "item-101", "amount": 120, "bidder": "bob"})
    check("bid 120 rejected, price stays 150", bid["status"] == "rejected" and bid["price"] == 150)

    step("7. A peer leaving (graceful): peer3 leaves")
    call(PORTS["peer3"], {"type": "CLIENT_LEAVE"})
    time.sleep(1)
    for n in ("peer1", "peer2", "peer4"):
        check(f"{n} no longer lists peer3", "peer3" not in status(n)["neighbors"])
    check("item-301 now unavailable (only peer3 hosted it)", lookup("peer1", "item-301") == [])
    check("other items still discoverable", lookup("peer2", "item-401")[0]["owner"] == "peer4")

    step("8. Failure: peer4 crashes without leaving (killed)")
    procs["peer4"].kill()
    time.sleep(3.5)                          # heartbeat interval is 2 s
    for n in ("peer1", "peer2"):
        check(f"{n} detected the failure and removed peer4", "peer4" not in status(n)["neighbors"])
    check("remaining peers still work: peer1 finds item-201 on peer2", lookup("peer1", "item-201")[0]["owner"] == "peer2")

    step("9. Rejoin: peer3 comes back and its item is discoverable again")
    start("peer3", join="peer1")
    time.sleep(0.5)
    check("item-301 found at peer3 again", lookup("peer2", "item-301")[0]["owner"] == "peer3")


def scenario_chain():
    step("CHAIN: peer1 - peer2 - peer3 - peer4 (every joiner makes only 1 link)")
    start("peer1")
    start("peer2", join="peer1", max_neighbors=1)
    start("peer3", join="peer2", max_neighbors=1)
    start("peer4", join="peer3", max_neighbors=1)
    time.sleep(0.5)
    check("peer1 only knows peer2", status("peer1")["neighbors"] == ["peer2"])

    step("Multi-hop lookup: peer1 looks up item-401 (3 hops away)")
    r = lookup("peer1", "item-401")
    check("found at peer4 via peer1 -> peer2 -> peer3 -> peer4", r and r[0]["path"] == ["peer1", "peer2", "peer3", "peer4"])

    step("TTL: the same lookup with ttl=2 cannot reach peer4")
    check("no results (TTL expired)", lookup("peer1", "item-401", ttl=2) == [])

    step("Overlay repair: peer2 leaves, peer1 and peer3 reconnect to each other")
    call(PORTS["peer2"], {"type": "CLIENT_LEAVE"})
    time.sleep(1)
    check("peer1 now linked to peer3", status("peer1")["neighbors"] == ["peer3"])
    r = lookup("peer1", "item-401")
    check("item-401 still found, route peer1 -> peer3 -> peer4", r and r[0]["path"] == ["peer1", "peer3", "peer4"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["mesh", "chain", "all"], default="all")
    args = parser.parse_args()
    try:
        if args.scenario in ("mesh", "all"):
            scenario_mesh()
            stop_all()
            time.sleep(0.5)
        if args.scenario in ("chain", "all"):
            scenario_chain()
    finally:
        stop_all()
    print("\n" + ("ALL CHECKS PASSED" if not failures else f"FAILED: {failures}"))
    sys.exit(1 if failures else 0)
