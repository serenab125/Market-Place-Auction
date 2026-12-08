"""User client, launcher and automated demo of the complete auction system.

Use the system (talks to the gateway on port 5010):
    python client.py lookup <query>                 find items on the P2P network
    python client.py bid <item_id> <amount> <bidder>
    python client.py close <item_id>                checkout: close the auction, pay the seller
    python client.py deposit <user> <amount>
    python client.py items                          current prices (from the replicated ledger)
    python client.py wallets

Inspect it:
    python client.py replicas                       role, sequence number, digest of each replica
    python client.py peers                          neighbors of each P2P peer
    python client.py events [word ...]              replica events ordered by Lamport time
    python client.py fault <replica_id> <before_replicate|after_replicate>

Run it:
    python client.py start [--show] [--keep-data]   start every service with one command
    python client.py stop                           stop every running service
    python client.py demo [--show]                  start everything, run all tests, PASS/FAIL
"""

import argparse
import glob
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

from messaging import request, HOST
from gateway import GATEWAY_PORT, REPLICA_PORTS, PEER_PORTS

PY = sys.executable

# ============================================================================ services
SERVICES = [
    ("broker", ["messaging.py", "broker"], 5003),
    ("subscriber", ["messaging.py", "subscriber", "subscriber1"], None),
    ("peer1", ["peer.py", "peer1", "7001"], 7001),
    ("peer2", ["peer.py", "peer2", "7002", "--join", "7001"], 7002),
    ("peer3", ["peer.py", "peer3", "7003", "--join", "7001"], 7003),
    ("peer4", ["peer.py", "peer4", "7004", "--join", "7002"], 7004),
    ("replica1", ["replica.py", "1"], 9001),
    ("replica2", ["replica.py", "2"], 9002),
    ("replica3", ["replica.py", "3"], 9003),
    ("gateway", ["gateway.py"], GATEWAY_PORT),
]
COMMANDS = {name: (cmd, port) for name, cmd, port in SERVICES}
procs = {}


def wait_port(port, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection((HOST, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def port_open(port):
    try:
        with socket.create_connection((HOST, port), timeout=0.5):
            return True
    except OSError:
        return False


def start_service(name, show=False):
    cmd, port = COMMANDS[name]
    if port and port_open(port):
        raise RuntimeError(f"port {port} for {name} is already in use by another program. "
                           f"Run 'python client.py stop' first.")
    os.makedirs("logs", exist_ok=True)
    out = None if show else open(os.path.join("logs", f"{name}.out"), "a")
    procs[name] = subprocess.Popen([PY] + cmd, stdin=subprocess.DEVNULL,
                                   stdout=out, stderr=subprocess.STDOUT if out else None)
    if port and not wait_port(port):
        raise RuntimeError(f"{name} did not start (see logs/{name}.out)")
    time.sleep(0.3 if name == "subscriber" else 0.1)
    if procs[name].poll() is not None:
        raise RuntimeError(f"{name} exited right after starting (see logs/{name}.out)")


def kill_service(name):
    """Kill a service like a crash. On Windows the whole process tree is killed: depending on
    how Python is installed, the started process can be a small launcher with Python as a child."""
    p = procs.pop(name, None)
    if p and p.poll() is None:
        if os.name == "nt":
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(p.pid)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            p.kill()
        p.wait()


def stop_leftovers():
    """Ask any service still running from an earlier run to exit. Returns the ports still busy."""
    stopped = []
    for name, _, port in SERVICES:
        if port and port_open(port):
            msg = {"type": "shutdown"} if name == "broker" else {"type": "SHUTDOWN"}
            try:
                request(port, msg, expect_reply=True, timeout=2.0)
            except OSError:
                pass
            stopped.append((name, port))
    busy = []
    for name, port in stopped:
        end = time.time() + 5
        while port_open(port) and time.time() < end:
            time.sleep(0.1)
        if port_open(port):
            busy.append(port)
    if stopped:
        print(f"  stopped running services: {[n for n, _ in stopped]}", flush=True)
        time.sleep(1)                      # let their subscriber and heartbeats exit too
    return busy


def ensure_clean_start():
    busy = stop_leftovers()
    if busy:
        print(f"Ports {busy} are still in use by another program. Close it and try again "
              f"(Windows: 'netstat -ano | findstr :<port>' shows its PID, 'taskkill /F /PID <pid>' ends it).")
        sys.exit(1)


def stop_all():
    for name in list(procs):
        kill_service(name)


def clean():
    shutil.rmtree("data", ignore_errors=True)
    shutil.rmtree("logs", ignore_errors=True)


def start_all(show=False):
    for name, _, _ in SERVICES:
        start_service(name, show)
        print(f"  started {name}", flush=True)


# ============================================================================ helpers
def gateway(message):
    return request(GATEWAY_PORT, message, expect_reply=True, timeout=60)


def replica_status(rid):
    try:
        return request(REPLICA_PORTS[rid], {"type": "CLIENT_STATUS"}, expect_reply=True, timeout=1.0)
    except OSError:
        return None


def load_events(directory=os.path.join("logs", "replica")):
    events = []
    for path in glob.glob(os.path.join(directory, "*.jsonl")):
        with open(path) as f:
            for line in f:
                try:
                    events.append(json.loads(line))
                except ValueError:
                    pass
    events.sort(key=lambda e: (e["L"], e["node"]))    # total order: Lamport time, then replica id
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
                bad.append(f"{e['mid']}: send L={s['L']} at replica{s['node']}, receive L={e['L']} at replica{e['node']}")
    return checked, bad


# ============================================================================ automated demo
failures = []


def step(title):
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}", flush=True)


def check(label, condition):
    print(f"   [{'PASS' if condition else 'FAIL'}] {label}", flush=True)
    if not condition:
        failures.append(label)


def demo_bid(item_id, amount, bidder, quiet=False):
    r = gateway({"type": "BID", "item_id": item_id, "amount": amount, "bidder": bidder})
    if not quiet:
        extra = f", reason: {r['reason']}" if "reason" in r else ""
        print(f"   bid {bidder} {amount} on {item_id}: {r['status']}{extra} "
              f"(replica {r.get('replica', '-')}, attempts {r.get('attempts', '-')})", flush=True)
    return r


def wait_primary(expected, alive, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        st = {r: replica_status(r) for r in alive}
        if all(s and s["leader"] == expected for s in st.values()) and st[expected]["role"] == "primary":
            return True
        time.sleep(0.3)
    return False


def show_replicas(alive):
    for r in REPLICA_PORTS:
        s = replica_status(r) if r in alive else None
        print(f"   replica{r}: " + (f"{s['role']:<8} seq={s['last_seq']:<3} digest={s['digest']}" if s else "DOWN"))


def consistent(alive):
    st = [replica_status(r) for r in alive]
    return all(st) and len({(s["last_seq"], s["digest"]) for s in st}) == 1 and not any(s["invariants"] for s in st)


def subscriber_saw(text, timeout=3):
    end = time.time() + timeout
    path = os.path.join("logs", "subscriber.out")
    while time.time() < end:
        if os.path.exists(path) and text in open(path).read():
            return True
        time.sleep(0.2)
    return False


def run_demo(show):
    step("1. COMPLETE SYSTEM STARTING: broker, subscriber, 4 peers (mesh), 3 replicas, gateway")
    start_all(show)
    check("replicas elect replica3 as primary (Bully, highest id)", wait_primary(3, [1, 2, 3]))
    peers = request(7001, {"type": "CLIENT_STATUS"}, expect_reply=True)
    check("P2P overlay is a full mesh (peer1 neighbors = peer2, peer3, peer4)",
          peers["neighbors"] == ["peer2", "peer3", "peer4"])
    check("all replicas start identical", consistent([1, 2, 3]))
    show_replicas([1, 2, 3])

    step("2. MAIN WORKFLOW: discover items on the P2P network, then bid through the gateway")
    found = gateway({"type": "LOOKUP", "query": "vintage"})
    print(f"   lookup 'vintage' -> {[(r['owner'], [i['name'] for i in r['items']], ' -> '.join(r['path'])) for r in found['results']]}")
    check("P2P lookup finds sellers peer1 and peer4", sorted(r["owner"] for r in found["results"]) == ["peer1", "peer4"])
    r = demo_bid("item-101", 150, "alice")
    check("alice's bid is accepted, seller peer1 found by P2P lookup", r["status"] == "accepted" and r["seller"] == "peer1")
    for s in r.get("steps", []):
        print(f"      {s}")
    check("the bid was replicated to all 3 replicas before commit", r.get("replicas") == 3)
    check("REPLICATION: all replicas have the same data (seq and digest)", consistent([1, 2, 3]))
    show_replicas([1, 2, 3])
    r = demo_bid("item-101", 140, "bob")
    check("bob's lower bid is rejected (amount not higher)", r["status"] == "rejected")
    r = demo_bid("item-101", 200, "bob")
    w = gateway({"type": "READ"})["wallets"]
    check("bob outbids alice: bob holds 200, alice's hold is released (multi-step transaction)",
          r["status"] == "accepted" and w["bob"]["held"] == 200 and w["alice"]["held"] == 0)
    r = demo_bid("item-301", 600, "carol")
    check("carol's bid of 600 is rejected: insufficient funds (balance 300)",
          r["status"] == "rejected" and "insufficient" in r["reason"])
    r = demo_bid("spaceship", 50, "alice")
    check("bid on an item nobody lists -> not_found", r["status"] == "not_found")
    check("PUB-SUB: subscriber notified of the new high bids",
          subscriber_saw("alice is the new high bidder") and subscriber_saw("bob is the new high bidder"))

    step("3. CONFLICTING BIDS AT THE SAME TIME: 4 bidders bid on item-102 at once")
    results = {}
    bids = [("alice", 70), ("bob", 90), ("carol", 80), ("dave", 75)]

    def run_bid(bidder, amount):
        results[bidder] = demo_bid("item-102", amount, bidder, quiet=True)

    threads = [threading.Thread(target=run_bid, args=b) for b in bids]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    item = gateway({"type": "READ"})["items"]["item-102"]
    accepted = sorted((r["seq"], b) for b, r in results.items() if r["status"] == "accepted")
    for b, r in results.items():
        print(f"   {b:<6} {dict(bids)[b]:>3}: {r['status']}" + (f" as seq {r['seq']}" if "seq" in r else f" ({r['reason']})"))
    print(f"   item-102 history: {[(x['bidder'], x['amount'], 'seq %d' % x['seq']) for x in item['bids']]}")
    check("the primary ran them one at a time: each accepted bid has its own sequence number",
          len({s for s, _ in accepted}) == len(accepted) > 0)
    check("no lost update: every accepted bid is higher than the one before, final price = highest bid (90)",
          all(a["amount"] < b["amount"] for a, b in zip(item["bids"], item["bids"][1:])) and item["price"] == 90)
    check("all replicas identical, only the leading bidder's money is held", consistent([1, 2, 3]))

    step("4. FAILURE: the PRIMARY (replica3) crashes")
    kill_service("replica3")
    data = gateway({"type": "READ"})
    check(f"reads keep working right away, served by a backup ({data.get('replica')}, {data.get('role')})",
          data.get("items", {}).get("item-101", {}).get("price") == 200)
    r = demo_bid("item-101", 250, "alice")
    check("FAILOVER: the gateway retries; the bid is committed by the new primary replica2",
          r["status"] == "accepted" and r["replica"] == "replica2")
    check("replica1 and replica2 are consistent", consistent([1, 2]))
    show_replicas([1, 2])

    step("5. RECOVERY: replica3 restarts with its old data from disk, catches up, takes over (Bully)")
    start_service("replica3", show)
    check("replica3 is primary again", wait_primary(3, [1, 2, 3]))
    check("replica3 caught up: all 3 replicas identical", consistent([1, 2, 3]))
    show_replicas([1, 2, 3])

    step("6. CRASH IN THE MIDDLE OF A TRANSACTION: primary replicates the bid, then dies before answering")
    request(REPLICA_PORTS[3], {"type": "CLIENT_FAULT", "point": "after_replicate"}, expect_reply=True)
    r = demo_bid("item-401", 300, "dave")
    check("the gateway retried with the SAME transaction id; the new primary returned the stored result",
          r["status"] == "accepted" and r.get("duplicate") is True and r["attempts"] > 1)
    procs.pop("replica3", None)
    item = gateway({"type": "READ"})["items"]["item-401"]
    check("the bid was applied EXACTLY ONCE (one bid in item-401's history)",
          [b["bidder"] for b in item["bids"]] == ["dave"] and item["price"] == 300)
    check("replica1 and replica2 are consistent", consistent([1, 2]))

    step("7. QUORUM: replica2 also crashes -> only replica1 is left")
    kill_service("replica2")
    check("replica1 becomes primary", wait_primary(1, [1]))
    r = demo_bid("item-201", 100, "carol")
    check("writes are REFUSED without a majority (1 of 3): no update that could be lost", r["status"] == "unavailable")
    data = gateway({"type": "READ"})
    check("reads still work from replica1", data.get("items", {}).get("item-401", {}).get("price") == 300)

    step("8. RECOVERY: replica2 and replica3 restart and are brought up to date")
    start_service("replica2", show)
    start_service("replica3", show)
    check("replica3 is primary", wait_primary(3, [1, 2, 3]))
    check("all 3 replicas identical again", consistent([1, 2, 3]))
    r = demo_bid("item-201", 100, "carol")
    check("writes work again", r["status"] == "accepted")
    show_replicas([1, 2, 3])

    step("9. CHECKOUT TRANSACTION: close the auction for item-101 (winner pays the seller)")
    r = gateway({"type": "CLOSE", "item_id": "item-101"})
    print(f"   close item-101: {r['status']}" + "".join(f"\n      {s}" for s in r.get("steps", [])))
    w = gateway({"type": "READ"})["wallets"]
    check("sold to alice for 250; alice pays 250, seller peer1 receives 250",
          r["status"] == "sold" and r["winner"] == "alice" and w["alice"]["balance"] == 250
          and w["peer1"]["balance"] == 250)
    r = gateway({"type": "CLOSE", "item_id": "item-101"})
    check("closing it again is rejected (no double payment)", r["status"] == "rejected")
    r = demo_bid("item-101", 300, "bob")
    check("bids on a sold item are rejected", r["status"] == "rejected")
    check("subscriber notified of the sale", subscriber_saw("SOLD to alice"))

    step("10. P2P FAILURE: seller peer4 crashes")
    kill_service("peer4")
    time.sleep(3)
    r = demo_bid("item-402", 120, "bob")
    check("item-402 cannot be discovered while its seller is offline -> not_found", r["status"] == "not_found")
    r = demo_bid("item-301", 550, "dave")
    check("other items are still discovered and bid on normally", r["status"] == "accepted")

    step("11. FINAL CHECKS")
    show_replicas([1, 2, 3])
    check("all replicas identical, no rule broken (money conserved, holds = leading bids)", consistent([1, 2, 3]))
    checked, bad = check_message_order(load_events())
    check(f"Lamport ordering: {checked} replica messages, L(send) < L(receive) for all", checked > 0 and not bad)


# ============================================================================ command line
def main():
    parser = argparse.ArgumentParser(description="Client, launcher and demo of the auction system")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("lookup"); p.add_argument("query")
    p = sub.add_parser("bid"); p.add_argument("item_id"); p.add_argument("amount", type=int); p.add_argument("bidder")
    p = sub.add_parser("close"); p.add_argument("item_id")
    p = sub.add_parser("deposit"); p.add_argument("user"); p.add_argument("amount", type=int)
    sub.add_parser("items")
    sub.add_parser("wallets")
    sub.add_parser("replicas")
    sub.add_parser("peers")
    sub.add_parser("stop")
    p = sub.add_parser("events"); p.add_argument("words", nargs="*", help="only events containing one of these")
    p = sub.add_parser("fault"); p.add_argument("replica", type=int)
    p.add_argument("point", choices=["before_replicate", "after_replicate"])
    p = sub.add_parser("start"); p.add_argument("--show", action="store_true"); p.add_argument("--keep-data", action="store_true")
    p = sub.add_parser("demo"); p.add_argument("--show", action="store_true")
    a = parser.parse_args()

    if a.cmd == "stop":
        busy = stop_leftovers()
        print("All services stopped." if not busy else f"Ports still in use: {busy}")
        return
    if a.cmd == "start":
        ensure_clean_start()
        if not a.keep_data:
            clean()
        try:
            start_all(a.show)
            print("\nSystem running. In another terminal try:  python client.py replicas   |   "
                  "python client.py bid item-101 150 alice\nCtrl+C stops everything.", flush=True)
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        finally:
            stop_all()
        return
    if a.cmd == "demo":
        ensure_clean_start()
        clean()
        try:
            run_demo(a.show)
        finally:
            stop_all()
        print("\n" + ("ALL CHECKS PASSED" if not failures else f"FAILED: {failures}"))
        sys.exit(1 if failures else 0)
    if a.cmd == "events":
        events = load_events()
        for e in events:
            if not a.words or any(w in e["text"] for w in a.words):
                print(f"L={e['L']:>4}  replica{e['node']}  {e['text']}")
        checked, bad = check_message_order(events)
        print(f"\nMessage ordering check: {checked} messages, {len(bad)} violation(s) of L(send) < L(receive)")
        for b in bad:
            print("  ", b)
        return

    try:
        if a.cmd == "replicas":
            out = {}
            for rid in REPLICA_PORTS:
                s = replica_status(rid)
                out[f"replica{rid}"] = {k: s[k] for k in ("role", "leader", "last_seq", "digest", "clock", "invariants")} if s else "DOWN"
        elif a.cmd == "peers":
            out = {}
            for port in PEER_PORTS:
                try:
                    s = request(port, {"type": "CLIENT_STATUS"}, expect_reply=True, timeout=1.0)
                    out[s["sender"]["name"]] = {"port": port, "neighbors": s["neighbors"],
                                                "items": [i["id"] for i in s["items"]]}
                except OSError:
                    out[f"port {port}"] = "DOWN"
        elif a.cmd == "fault":
            out = request(REPLICA_PORTS[a.replica], {"type": "CLIENT_FAULT", "point": a.point}, expect_reply=True)
        elif a.cmd in ("items", "wallets"):
            data = gateway({"type": "READ"})
            if "items" not in data:
                out = data
            elif a.cmd == "items":
                out = {"served_by": f"{data['replica']} ({data['role']})", "seq": data["last_seq"],
                       "items": {i: f"{v['name']}: {v['price']} by {v['high_bidder'] or '-'} [{v['status']}], "
                                    f"seller {v['seller']}" for i, v in data["items"].items()}}
            else:
                out = {"served_by": f"{data['replica']} ({data['role']})", "seq": data["last_seq"],
                       "wallets": data["wallets"]}
        else:
            msg = {"lookup": lambda: {"type": "LOOKUP", "query": a.query},
                   "bid": lambda: {"type": "BID", "item_id": a.item_id, "amount": a.amount, "bidder": a.bidder},
                   "close": lambda: {"type": "CLOSE", "item_id": a.item_id},
                   "deposit": lambda: {"type": "DEPOSIT", "user": a.user, "amount": a.amount}}[a.cmd]()
            out = gateway(msg)
        print(json.dumps(out, indent=2))
    except OSError as err:
        print(f"Could not reach the service: {err}")
        sys.exit(1)


if __name__ == "__main__":
    main()
