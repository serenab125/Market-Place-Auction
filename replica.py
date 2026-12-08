"""Replica of the auction ledger: coordination (Milestone 4) + replication, transactions and
fault tolerance (Milestone 5).

Each replica
  * keeps a LAMPORT LOGICAL CLOCK; every replica-to-replica message carries its timestamp,
  * takes part in BULLY LEADER ELECTION; the leader is the PRIMARY,
  * detects a failed primary with HEARTBEATS and elects a new one,
  * keeps a full copy of the AUCTION LEDGER (items, bids, wallets) on disk,
  * as primary: runs every transaction one at a time (so conflicting bids can never overwrite
    each other), gives it the next sequence number and REPLICATES it to the backups; it
    commits when a MAJORITY of replicas have it.

Lamport clock rules
    local event / before sending :  C = C + 1           (the message carries ts = C)
    on receiving a message (ts)  :  C = max(C, ts) + 1

Usage:
    python replica.py <id> [--replicas 3] [--fresh]      e.g. python replica.py 1   (port 9001)
"""

import argparse
import copy
import hashlib
import json
import logging
import os
import threading
import time

from messaging import setup_logging, request, publish, listen, shutdown_soon
from peer import SEED_ITEMS

REPLICA_BASE_PORT = 9000          # replica i listens on 9000 + i
DEFAULT_REPLICAS = 3
HEARTBEAT_INTERVAL = 1.0          # seconds between heartbeats to the primary
OK_TIMEOUT = 1.0                  # election: wait this long for an OK from a higher replica
COORDINATOR_WAIT = 3.0            # election: after an OK, wait this long for COORDINATOR
DATA_DIR = "data"
EVENT_DIR = os.path.join("logs", "replica")

# Starting wallets. The items come from the seller peers' listings (SEED_ITEMS in peer.py).
START_WALLETS = {"alice": 500, "bob": 500, "carol": 300, "dave": 1000}


# ============================================================================ the ledger (replicated data)
class TxnError(Exception):
    """A business rule failed: the transaction is rejected and nothing is changed."""


def initial_state():
    items = {}
    for seller, listed in SEED_ITEMS.items():
        for item_id, name, price in listed:
            items[item_id] = new_item(item_id, name, seller, price)
    wallets = {u: {"balance": b, "held": 0} for u, b in START_WALLETS.items()}
    for seller in SEED_ITEMS:
        wallets[seller] = {"balance": 0, "held": 0}
    # txns: transaction id -> result (answers retries instead of applying twice)
    return {"items": items, "wallets": wallets, "txns": {}, "log": [], "last_seq": 0, "deposits": 0}


def new_item(item_id, name, seller, start_price):
    return {"id": item_id, "name": name, "seller": seller, "start_price": start_price,
            "price": start_price, "high_bidder": None, "status": "open", "bids": []}


def wallet(state, user):
    return state["wallets"].setdefault(user, {"balance": 0, "held": 0})


def execute(state, op, args, seq=None, lamport=None, txn_id=None):
    """Run one transaction on `state`. Every check comes first, then every change, so a
    transaction either does all of its steps or none (TxnError, state untouched)."""
    if op == "bid":
        return txn_bid(state, args, seq, lamport, txn_id)
    if op == "close":
        return txn_close(state, args)
    if op == "deposit":
        return txn_deposit(state, args)
    raise TxnError(f"unknown operation {op}")


def txn_bid(state, a, seq, lamport, txn_id):
    item_id, bidder, amount = a["item_id"], a["bidder"], int(a["amount"])
    steps = []
    # ---- phase 1: check everything, change nothing
    item = state["items"].get(item_id)
    if item is None:
        listing = a.get("listing")                 # an item a seller listed later on the P2P network
        if not listing:
            raise TxnError(f"unknown item {item_id}")
        item = new_item(item_id, listing["name"], listing["seller"], int(listing["price"]))
        steps.append(f"1. item {item_id} opened from the P2P listing of {listing['seller']}")
    else:
        steps.append(f"1. item {item_id} found")
    if item["status"] != "open":
        raise TxnError(f"auction for {item_id} is {item['status']}")
    if bidder == item["seller"]:
        raise TxnError("a seller cannot bid on their own item")
    if amount <= item["price"]:
        raise TxnError(f"bid {amount} is not higher than the current price {item['price']}")
    steps.append(f"2. amount {amount} > current price {item['price']}")
    w = state["wallets"].get(bidder, {"balance": 0, "held": 0})
    extra = amount - (item["price"] if item["high_bidder"] == bidder else 0)
    available = w["balance"] - w["held"]
    if extra > available:
        raise TxnError(f"insufficient funds: {bidder} has {available} available, needs {extra}")
    steps.append(f"3. {bidder} has {available} available, needs {extra}")
    # ---- phase 2: apply every step (cannot fail any more)
    previous = item["high_bidder"]
    state["items"][item_id] = item
    wallet(state, bidder)["held"] += extra
    steps.append(f"4. hold {extra} on {bidder}'s wallet")
    if previous and previous != bidder:
        wallet(state, previous)["held"] -= item["price"]
        steps.append(f"5. release {item['price']} held for previous leader {previous}")
    else:
        steps.append("5. no previous leader to release")
    item["price"], item["high_bidder"] = amount, bidder
    item["bids"].append({"bidder": bidder, "amount": amount, "seq": seq, "lamport": lamport, "txn": txn_id})
    steps.append(f"6. {item['name']} high bid is now {amount} by {bidder}")
    return {"status": "accepted", "item_id": item_id, "item": item["name"], "price": amount,
            "bidder": bidder, "previous_high_bidder": previous, "steps": steps}


def txn_close(state, a):
    """Checkout: close the auction and pay the seller from the winner's held money."""
    item_id = a["item_id"]
    item = state["items"].get(item_id)
    if item is None:
        raise TxnError(f"unknown item {item_id}")
    if item["status"] != "open":
        raise TxnError(f"auction for {item_id} is already {item['status']}")
    winner, price, seller = item["high_bidder"], item["price"], item["seller"]
    if winner is None:
        item["status"] = "closed"
        return {"status": "closed_unsold", "item_id": item_id, "item": item["name"],
                "steps": ["1. auction closed", "2. no bids: item not sold"]}
    w, s = wallet(state, winner), wallet(state, seller)
    w["held"] -= price
    w["balance"] -= price
    s["balance"] += price
    item["status"], item["winner"] = "sold", winner
    return {"status": "sold", "item_id": item_id, "item": item["name"], "winner": winner,
            "seller": seller, "price": price,
            "steps": ["1. auction closed", f"2. {price} taken from {winner}'s held money",
                      f"3. {price} paid to seller {seller}", f"4. {item['name']} marked sold to {winner}"]}


def txn_deposit(state, a):
    user, amount = a["user"], int(a["amount"])
    if amount <= 0:
        raise TxnError("deposit must be positive")
    wallet(state, user)["balance"] += amount
    state["deposits"] += amount
    return {"status": "deposited", "user": user, "balance": state["wallets"][user]["balance"]}


def apply_entry(state, entry):
    """Apply one committed log entry (the primary and every backup run exactly this)."""
    result = execute(state, entry["op"], entry["args"], entry["seq"], entry["lamport"], entry["txn_id"])
    result["seq"] = entry["seq"]
    state["txns"][entry["txn_id"]] = result
    state["log"].append({k: entry[k] for k in ("seq", "txn_id", "op", "args", "lamport")})
    state["last_seq"] = entry["seq"]
    return result


def digest(state):
    """Short fingerprint of the data. Equal digests = identical replicas."""
    data = {k: state[k] for k in ("items", "wallets", "last_seq")}
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:12]


def check_invariants(state):
    """Rules that must always hold. Returns a list of problems (empty = consistent)."""
    problems = []
    total = sum(w["balance"] for w in state["wallets"].values())
    expected = sum(START_WALLETS.values()) + state["deposits"]
    if total != expected:
        problems.append(f"money not conserved: total {total}, expected {expected}")
    for user, w in state["wallets"].items():
        leading = sum(i["price"] for i in state["items"].values()
                      if i["status"] == "open" and i["high_bidder"] == user)
        if w["held"] != leading:
            problems.append(f"{user}: held {w['held']} but leads bids worth {leading}")
        if w["held"] > w["balance"] or w["balance"] < 0:
            problems.append(f"{user}: balance {w['balance']}, held {w['held']}")
    return problems


# ============================================================================ logical clock + event log
class LamportClock:
    def __init__(self, start=0):
        self.time = start
        self._lock = threading.Lock()

    def tick(self):
        """Local event or send: C = C + 1."""
        with self._lock:
            self.time += 1
            return self.time

    def update(self, received_ts):
        """Receive: C = max(C, ts) + 1. Returns (old C, new C) so the update can be logged."""
        with self._lock:
            old = self.time
            self.time = max(self.time, received_ts) + 1
            return old, self.time

    def read(self):
        with self._lock:
            return self.time


class EventLog:
    """Writes every event with its Lamport time to the terminal, logs/replicaN.log and
    logs/replica/replicaN.jsonl (client.py events merges these into one ordered history)."""

    def __init__(self, replica_id):
        self.replica_id = replica_id
        os.makedirs(EVENT_DIR, exist_ok=True)
        self.path = os.path.join(EVENT_DIR, f"replica{replica_id}.jsonl")
        self._lock = threading.Lock()

    def last_clock(self):
        """A restarted replica continues from its last logged time: its clock never goes back."""
        last = 0
        if os.path.exists(self.path):
            with open(self.path) as f:
                for line in f:
                    try:
                        last = max(last, json.loads(line)["L"])
                    except (ValueError, KeyError):
                        pass
        return last

    def write(self, L, kind, text, **extra):
        logging.info(f"L={L:<4} {text}")
        record = {"L": L, "node": self.replica_id, "kind": kind, "text": text, "wall": round(time.time(), 3), **extra}
        with self._lock, open(self.path, "a") as f:
            f.write(json.dumps(record) + "\n")


# ============================================================================ the replica process
class Replica:
    def __init__(self, replica_id, n_replicas=DEFAULT_REPLICAS, fresh=False):
        self.id = replica_id
        self.name = f"replica{replica_id}"
        self.port = REPLICA_BASE_PORT + replica_id
        self.all_ids = list(range(1, n_replicas + 1))
        self.n = n_replicas
        self.majority = n_replicas // 2 + 1

        self.events = EventLog(replica_id)
        self.clock = LamportClock(self.events.last_clock())
        self.lock = threading.RLock()          # leader / election state
        self.txn_lock = threading.RLock()      # transactions are applied one at a time, in order
        self.running = True

        self.leader = None
        self.electing = False
        self.coordinator_seen = threading.Event()
        self.ready = False                     # True once a new primary has synchronized
        self.fault = None                      # fault injection for the demo

        os.makedirs(DATA_DIR, exist_ok=True)
        self.data_path = os.path.join(DATA_DIR, f"{self.name}.json")
        self.loaded_from_disk = os.path.exists(self.data_path) and not fresh
        if self.loaded_from_disk:
            with open(self.data_path) as f:
                self.data = json.load(f)
        else:
            self.data = initial_state()
            self.save()

    @staticmethod
    def nm(replica_id):
        return f"replica{replica_id}"

    def role(self):
        if self.leader == self.id:
            return "primary" if self.ready else "primary (synchronizing)"
        return "backup"

    # ------------------------------------------------------------------ storage
    def save(self):
        tmp = self.data_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.data, f)
        os.replace(tmp, self.data_path)        # atomic: a crash never leaves half a file

    def install(self, snapshot):
        self.data = snapshot
        self.save()

    # ------------------------------------------------------------------ messages with Lamport timestamps
    def local(self, text, **extra):
        L = self.clock.tick()
        self.events.write(L, "local", text, **extra)
        return L

    @staticmethod
    def payload(msg):
        body = {k: v for k, v in msg.items() if k not in ("type", "sender", "ts", "mid")}
        text = json.dumps(body)
        if len(text) > 300:                    # large payloads (snapshots) are shortened in the log
            text = text[:300] + " ...}"
        return f" {text}" if body else ""

    def send(self, target, msg, expect_reply=False, timeout=2.0, quiet=False):
        """Stamp the message (C = C + 1, ts = C) and send it. Raises OSError if unreachable."""
        L = self.clock.tick()
        msg = dict(msg, sender=self.id, ts=L, mid=f"{self.name}-{L}")
        if not quiet:
            self.events.write(L, "send", f"SEND {msg['type']:<14} -> {self.nm(target)} [ts={L}]{self.payload(msg)}",
                              type=msg["type"], mid=msg["mid"], peer=target)
        reply = request(REPLICA_BASE_PORT + target, msg, expect_reply, timeout)
        if reply is not None and "ts" in reply:
            self.receive(reply, quiet)
        return reply

    def receive(self, msg, quiet=False):
        old, L = self.clock.update(msg["ts"])
        if not quiet:
            self.events.write(L, "recv", f"RECV {msg['type']:<14} <- {self.nm(msg['sender'])} [ts={msg['ts']}] "
                                         f"clock max({old},{msg['ts']})+1={L}{self.payload(msg)}",
                              type=msg["type"], mid=msg.get("mid"), peer=msg["sender"])
        return L

    # ------------------------------------------------------------------ server
    def start(self):
        if self.loaded_from_disk:
            self.local(f"RECOVERY FROM DISK: loaded {self.data_path}, last seq {self.data['last_seq']}, "
                       f"digest {digest(self.data)}")
        else:
            self.local(f"FRESH STATE: {len(self.data['items'])} items, wallets {sorted(self.data['wallets'])}")
        server = listen(self.port)
        self.local(f"START {self.name} on port {self.port}, clock={self.clock.read()}")
        threading.Thread(target=self.accept_loop, args=(server,), daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        self.start_election("replica started")

    def accept_loop(self, server):
        while self.running:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()

    def handle(self, conn):
        try:
            with conn:
                conn.settimeout(10)
                line = conn.makefile("rb").readline()
                if not line:
                    return
                msg = json.loads(line.decode())
                kind = msg.get("type", "")
                quiet = kind in ("PING", "CLIENT_STATUS")   # polled often; not printed
                from_replica = "ts" in msg
                if from_replica:
                    self.receive(msg, quiet)
                elif not quiet:
                    self.local(f"CLIENT command {kind}{self.payload(msg)}")
                reply = self.dispatch(kind, msg)
                if reply is None:
                    return
                if from_replica:                            # replies are messages too: stamp them
                    L = self.clock.tick()
                    reply = dict(reply, sender=self.id, ts=L, mid=f"{self.name}-{L}")
                    if not quiet:
                        self.events.write(L, "send", f"SEND {reply['type']:<14} -> {self.nm(msg['sender'])} "
                                                     f"[ts={L}]{self.payload(reply)}",
                                          type=reply["type"], mid=reply["mid"], peer=msg["sender"])
                conn.sendall((json.dumps(reply) + "\n").encode())
        except (OSError, ValueError) as err:
            logging.warning(f"Error handling connection: {err}")

    def dispatch(self, kind, msg):
        sender = msg.get("sender")
        if kind == "PING":
            return {"type": "PONG", "leader": self.leader}
        if kind == "ELECTION":
            self.start_election(f"ELECTION received from lower {self.nm(sender)}")
            return {"type": "OK"}
        if kind == "COORDINATOR":
            self.on_coordinator(sender)
            return {"type": "ACK"}
        if kind == "REPLICATE":
            return self.on_replicate(sender, msg["entry"])
        if kind == "REPL_SUMMARY":
            return {"type": "SUMMARY", "last_seq": self.data["last_seq"], "digest": digest(self.data)}
        if kind == "SNAPSHOT_REQUEST":
            return {"type": "SNAPSHOT", "snapshot": self.data}
        if kind == "SNAPSHOT_PUSH":
            return self.on_snapshot(sender, msg["snapshot"])
        if kind == "CLIENT_TXN":
            return self.handle_txn(msg["txn_id"], msg["op"], msg["args"])
        if kind == "CLIENT_READ":
            return {"type": "READ", "replica": self.name, "role": self.role(), "last_seq": self.data["last_seq"],
                    "digest": digest(self.data), "items": self.data["items"], "wallets": self.data["wallets"]}
        if kind == "CLIENT_STATUS":
            return {"type": "STATUS", "replica": self.name, "clock": self.clock.read(), "leader": self.leader,
                    "electing": self.electing, "role": self.role(), "ready": self.ready,
                    "last_seq": self.data["last_seq"], "digest": digest(self.data),
                    "invariants": check_invariants(self.data)}
        if kind == "SHUTDOWN":
            shutdown_soon()
            return {"type": "BYE", "replica": self.name}
        if kind == "CLIENT_FAULT":
            self.fault = msg["point"]
            self.local(f"FAULT INJECTION armed: crash {self.fault.replace('_', ' ')} on the next transaction")
            return {"type": "OK", "replica": self.name, "fault": self.fault}
        logging.warning(f"Unknown message type: {kind}")
        return None

    def crash(self):
        logging.warning(f"CRASH: {self.name} stops abruptly without telling anyone")
        os._exit(1)

    # ------------------------------------------------------------------ fault detection (heartbeat)
    def heartbeat_loop(self):
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            leader = self.leader
            if leader is None:
                self.start_election("no primary known")
            elif leader != self.id:
                try:
                    self.send(leader, {"type": "PING"}, expect_reply=True, timeout=1.0, quiet=True)
                except OSError:
                    with self.lock:
                        if self.leader == leader:
                            self.leader = None
                    self.local(f"HEARTBEAT: primary {self.nm(leader)} did not answer -> PRIMARY FAILURE detected")
                    self.start_election(f"primary {self.nm(leader)} failed")
            elif self.ready:
                self.check_followers()

    def check_followers(self):
        """As primary: every replica must agree that I am the primary. A higher replica that is
        alive should lead (bully), and a lower one that follows someone else is told again."""
        for r in self.all_ids:
            if r == self.id:
                continue
            try:
                pong = self.send(r, {"type": "PING"}, expect_reply=True, timeout=1.0, quiet=True)
            except OSError:
                continue
            if r > self.id:
                self.local(f"HEARTBEAT: higher {self.nm(r)} is alive -> election so the highest replica leads")
                self.start_election(f"higher {self.nm(r)} is alive")
                return
            if pong.get("leader") != self.id:
                self.local(f"HEARTBEAT: {self.nm(r)} follows {self.nm(pong.get('leader'))}, not me -> sending COORDINATOR")
                try:
                    self.send(r, {"type": "COORDINATOR"}, expect_reply=True, timeout=2.0)
                except OSError:
                    pass

    # ------------------------------------------------------------------ Bully election
    def start_election(self, reason):
        with self.lock:
            if self.electing or not self.running:
                return
            self.electing = True
        threading.Thread(target=self.run_election, args=(reason,), daemon=True).start()

    def run_election(self, reason):
        higher = [i for i in self.all_ids if i > self.id]
        try:
            while self.running:
                self.coordinator_seen.clear()
                self.local(f"ELECTION started ({reason}); sending ELECTION to higher replicas "
                           f"{[self.nm(h) for h in higher]}")
                got_ok = False
                for h in higher:
                    try:
                        reply = self.send(h, {"type": "ELECTION"}, expect_reply=True, timeout=OK_TIMEOUT)
                        got_ok = got_ok or (reply or {}).get("type") == "OK"
                    except OSError:
                        self.local(f"ELECTION: {self.nm(h)} did not answer (down)")
                with self.lock:
                    higher_leader = self.coordinator_seen.is_set() and (self.leader or 0) > self.id
                if higher_leader:              # a higher replica announced itself during this election
                    self.local(f"ELECTION: {self.nm(self.leader)} announced itself meanwhile; it stays primary")
                    return
                if not got_ok:
                    self.become_primary()
                    return
                self.local("ELECTION: a higher replica answered OK, it takes over; waiting for COORDINATOR")
                if self.coordinator_seen.wait(COORDINATOR_WAIT):
                    return
                reason = "OK received but no COORDINATOR arrived in time"
        finally:
            with self.lock:
                self.electing = False

    def become_primary(self):
        with self.txn_lock:                   # no transaction runs until the sync is done
            with self.lock:
                self.leader = self.id
                self.ready = False
            self.coordinator_seen.set()
            self.local(f"ELECTION WON: {self.name} is the new PRIMARY")
            for other in self.all_ids:
                if other < self.id:
                    try:                       # acknowledged, so every replica knows its primary
                        self.send(other, {"type": "COORDINATOR"}, expect_reply=True, timeout=2.0)
                    except OSError:
                        self.local(f"COORDINATOR: {self.nm(other)} is down")
            if self.leader != self.id:
                return
            self.sync_as_primary()
            with self.lock:
                if self.leader != self.id:     # a higher replica took over during the sync
                    return
                self.ready = True
        self.local(f"PRIMARY READY: {self.name} accepts transactions (last seq {self.data['last_seq']}, "
                   f"digest {digest(self.data)})")

    def on_coordinator(self, sender):
        if sender < self.id:
            self.local(f"COORDINATOR from lower {self.nm(sender)}: I have a higher id, starting election (bully)")
            self.start_election(f"lower {self.nm(sender)} claimed leadership")
            return
        with self.lock:
            if self.leader == self.id and sender != self.id:
                self.local(f"STEP DOWN: {self.nm(sender)} has a higher id and is now primary")
            self.leader = sender
            self.ready = False
        self.coordinator_seen.set()
        self.local(f"PRIMARY is now {self.nm(sender)}")

    # ------------------------------------------------------------------ recovery: a new primary synchronizes
    def sync_as_primary(self):
        """Adopt the most up-to-date copy among the live replicas, then bring the others up to date."""
        summaries = {}
        for r in self.all_ids:
            if r == self.id:
                continue
            try:
                summaries[r] = self.send(r, {"type": "REPL_SUMMARY"}, expect_reply=True, timeout=1.0)
            except OSError:
                self.local(f"SYNC: {self.nm(r)} is down")
        mine = self.data["last_seq"]
        best = max(summaries, key=lambda r: summaries[r]["last_seq"], default=None)
        if best is not None and summaries[best]["last_seq"] > mine:
            try:
                snap = self.send(best, {"type": "SNAPSHOT_REQUEST"}, expect_reply=True, timeout=3.0)
                self.install(snap["snapshot"])
                self.local(f"CATCH-UP: {self.nm(best)} was ahead (seq {summaries[best]['last_seq']} > {mine}); "
                           f"adopted its state")
            except OSError:
                self.local(f"CATCH-UP: could not fetch the state of {self.nm(best)}")
        for r, s in summaries.items():
            if s["last_seq"] != self.data["last_seq"] or s["digest"] != digest(self.data):
                self.push_snapshot(r, f"was at seq {s['last_seq']}")
        self.local(f"SYNC DONE: all live replicas at seq {self.data['last_seq']}")

    def push_snapshot(self, r, why=""):
        self.local(f"STATE TRANSFER to {self.nm(r)} ({why}): sending snapshot at seq {self.data['last_seq']}")
        try:
            self.send(r, {"type": "SNAPSHOT_PUSH", "snapshot": self.data}, expect_reply=True, timeout=3.0)
            return True
        except OSError:
            return False

    def on_snapshot(self, sender, snapshot):
        with self.txn_lock:
            if sender != self.leader:
                return {"type": "REPL_NACK", "reason": "not my primary", "last_seq": self.data["last_seq"]}
            self.install(snapshot)
        self.local(f"STATE TRANSFER from {self.nm(sender)}: now at seq {self.data['last_seq']}, "
                   f"digest {digest(self.data)}")
        return {"type": "REPL_ACK", "last_seq": self.data["last_seq"]}

    # ------------------------------------------------------------------ backup side of replication
    def on_replicate(self, sender, entry):
        with self.txn_lock:
            last = self.data["last_seq"]
            if sender != self.leader:          # fencing: only the current primary may write
                self.local(f"REPLICATE seq {entry['seq']} from {self.nm(sender)} refused: my primary is "
                           f"{self.nm(self.leader) if self.leader else 'unknown'}")
                return {"type": "REPL_NACK", "reason": "not my primary", "last_seq": last}
            if entry["seq"] <= last and self.data["log"][entry["seq"] - 1]["txn_id"] == entry["txn_id"]:
                return {"type": "REPL_ACK", "last_seq": last}                 # already have it
            if entry["seq"] != last + 1:
                self.local(f"REPLICATE seq {entry['seq']}: I am at seq {last}, asking for a snapshot")
                return {"type": "REPL_NACK", "reason": "out of sequence", "last_seq": last}
            try:
                result = apply_entry(self.data, entry)
            except TxnError as err:
                self.local(f"REPLICATE seq {entry['seq']}: cannot apply ({err}), asking for a snapshot")
                return {"type": "REPL_NACK", "reason": str(err), "last_seq": last}
            self.save()
        self.local(f"BACKUP APPLIED seq {entry['seq']} ({entry['op']} {entry['txn_id']}): {result['status']}, "
                   f"digest {digest(self.data)}")
        return {"type": "REPL_ACK", "last_seq": entry["seq"]}

    # ------------------------------------------------------------------ primary side: transactions
    def handle_txn(self, txn_id, op, args):
        # txn_lock = mutual exclusion on the ledger: one transaction at a time, so two
        # conflicting bids can never both read the old price (no lost updates)
        with self.txn_lock:
            if self.leader != self.id or not self.ready:
                return {"type": "TXN_RESULT", "status": "not_primary", "primary": self.leader, "replica": self.name}

            done = self.data["txns"].get(txn_id)
            if done is not None:
                self.local(f"TXN {txn_id}: already committed at seq {done['seq']} -> returning the stored "
                           f"result (retry, not applied twice)")
                return dict(done, type="TXN_RESULT", duplicate=True, replica=self.name)

            try:
                execute(copy.deepcopy(self.data), op, args)          # check every step on a copy
            except TxnError as err:
                self.local(f"TXN {txn_id} {op} {json.dumps(args)}: REJECTED ({err})")
                return {"type": "TXN_RESULT", "status": "rejected", "reason": str(err), "replica": self.name}

            seq = self.data["last_seq"] + 1
            L = self.local(f"TXN {txn_id} {op} {json.dumps(args)}: all checks passed, replicating as seq {seq}")
            entry = {"seq": seq, "txn_id": txn_id, "op": op, "args": args, "lamport": L}
            if self.fault == "before_replicate":
                self.crash()

            acks = self.replicate(entry)
            if acks + 1 < self.majority:
                self.local(f"TXN {txn_id} seq {seq}: only {acks + 1} of {self.n} replicas have it "
                           f"(majority {self.majority} needed) -> NOT committed")
                return {"type": "TXN_RESULT", "status": "unavailable", "replica": self.name,
                        "reason": f"only {acks + 1} of {self.n} replicas reachable, {self.majority} needed"}
            if self.fault == "after_replicate":
                self.crash()

            result = apply_entry(self.data, entry)
            self.save()
            self.local(f"COMMIT seq {seq} ({acks + 1}/{self.n} replicas): {result['status']} "
                       f"| steps: {' | '.join(result.get('steps', []))}")
        self.notify(result)
        return dict(result, type="TXN_RESULT", replica=self.name, replicas=acks + 1)

    def replicate(self, entry):
        acks = 0
        for r in self.all_ids:
            if r == self.id:
                continue
            try:
                reply = self.send(r, {"type": "REPLICATE", "entry": entry}, expect_reply=True, timeout=2.0)
                if reply["type"] == "REPL_NACK" and reply.get("reason") == "not my primary" and r < self.id:
                    self.send(r, {"type": "COORDINATOR"}, expect_reply=True, timeout=2.0)
                    reply = self.send(r, {"type": "REPLICATE", "entry": entry}, expect_reply=True, timeout=2.0)
                if reply["type"] == "REPL_NACK" and reply.get("reason") != "not my primary":
                    if self.push_snapshot(r, f"was at seq {reply['last_seq']}"):
                        reply = self.send(r, {"type": "REPLICATE", "entry": entry}, expect_reply=True, timeout=2.0)
                if reply["type"] == "REPL_ACK":
                    acks += 1
            except OSError:
                self.local(f"REPLICATE: {self.nm(r)} unreachable -> backup failure detected, continuing without it")
        return acks

    def notify(self, result):
        """Publish the committed change on the pub-sub broker (messaging.py)."""
        if result["status"] == "accepted":
            event = {"event": "new_high_bid", "item": result["item"], "price": result["price"],
                     "bidder": result["bidder"], "seq": result["seq"]}
        elif result["status"] == "sold":
            event = {"event": "sold", "item": result["item"], "price": result["price"],
                     "bidder": result["winner"], "seller": result["seller"], "seq": result["seq"]}
        else:
            return
        threading.Thread(target=publish, args=("bids", event), daemon=True).start()


def main():
    parser = argparse.ArgumentParser(description="Auction ledger replica (primary-backup)")
    parser.add_argument("id", type=int, help="replica id (1..N); replica i listens on port 9000+i")
    parser.add_argument("--replicas", type=int, default=DEFAULT_REPLICAS)
    parser.add_argument("--fresh", action="store_true", help="ignore the saved data and start from the seed data")
    args = parser.parse_args()
    setup_logging(f"REPLICA{args.id}", f"replica{args.id}.log")
    Replica(args.id, args.replicas, args.fresh).start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        os._exit(0)


if __name__ == "__main__":
    main()
