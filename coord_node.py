"""Coordination node for the auction system (Milestone 4).

Every node
  * keeps a LAMPORT LOGICAL CLOCK; every message carries the sender's timestamp (`ts`),
  * takes part in BULLY LEADER ELECTION (highest live id wins),
  * uses CENTRALIZED MUTUAL EXCLUSION: the elected leader is also the lock coordinator.
    Requests are queued and granted in LAMPORT TIMESTAMP ORDER (req_ts, node id),
  * protects the SHARED RESOURCE (shared/auction_item.json, see shared_resource.py):
    a bid is only applied inside the critical section,
  * detects a failed leader with heartbeats, elects a new one, and the new coordinator
    rebuilds the lock state by asking every node (STATE_QUERY) before granting again.

Usage:
    python coord_node.py <id> [--nodes 4] [--hold 0.3] [--no-mutex]
    e.g. python coord_node.py 1      -> node1 on port 8001

Lamport clock rules
    local event / before sending :  C = C + 1           (the message carries ts = C)
    on receiving a message (ts)  :  C = max(C, ts) + 1
Every event is written to the terminal, to logs/<node>.log and, as JSON, to
logs/coord/<node>.jsonl (used by order_events.py to print one ordered history).
"""

import argparse
import json
import logging
import os
import socket
import sys
import threading
import time

from messages import setup_logging, HOST
import shared_resource

BASE_PORT = 8000            # node i listens on 8000 + i
DEFAULT_NODES = 4
HEARTBEAT_INTERVAL = 1.0    # seconds between heartbeats to the leader
OK_TIMEOUT = 1.0            # how long to wait for an OK from a higher node
COORDINATOR_WAIT = 3.0      # after an OK, wait this long for COORDINATOR, else re-elect
DEFAULT_HOLD = 0.3          # seconds a node spends inside the critical section
ACQUIRE_TIMEOUT = 60.0
EVENT_DIR = os.path.join("logs", "coord")


def port_of(node_id):
    return BASE_PORT + node_id


def request(port, message, expect_reply=False, timeout=2.0):
    """One short TCP connection: send one JSON line, optionally read one JSON line back."""
    with socket.create_connection((HOST, port), timeout=timeout) as sock:
        sock.sendall((json.dumps(message) + "\n").encode())
        if not expect_reply:
            return None
        line = sock.makefile("rb").readline()
        if not line:
            raise OSError("connection closed without a reply")
        try:
            return json.loads(line.decode())
        except ValueError as err:
            raise OSError(f"bad reply: {err}")


# ---------------------------------------------------------------------------- logical clock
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
    """Writes every event with its Lamport time to the terminal/log file and to a JSONL file."""

    def __init__(self, node_id):
        self.node_id = node_id
        os.makedirs(EVENT_DIR, exist_ok=True)
        self.path = os.path.join(EVENT_DIR, f"node{node_id}.jsonl")
        self._lock = threading.Lock()

    def last_clock(self):
        """A restarted node continues from its last logged time, so its clock never goes back."""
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
        record = {"L": L, "node": self.node_id, "kind": kind, "text": text,
                  "wall": round(time.time(), 3), **extra}
        with self._lock, open(self.path, "a") as f:
            f.write(json.dumps(record) + "\n")


# ---------------------------------------------------------------------------- the node
class Node:
    def __init__(self, node_id, n_nodes=DEFAULT_NODES, hold_time=DEFAULT_HOLD, use_mutex=True):
        self.id = node_id
        self.name = f"node{node_id}"
        self.port = port_of(node_id)
        self.all_ids = list(range(1, n_nodes + 1))
        self.hold_time = hold_time
        self.use_mutex = use_mutex

        self.events = EventLog(node_id)
        self.clock = LamportClock(self.events.last_clock())
        self.lock = threading.RLock()          # protects leader / requester state
        self.running = True
        self.server = None

        # election state
        self.leader = None
        self.electing = False
        self.coordinator_seen = threading.Event()

        # coordinator state (only used while this node is the leader)
        self.coord_lock = threading.RLock()
        self.holder = None                     # node id currently in the critical section
        self.queue = {}                        # node id -> Lamport timestamp of its request
        self.recovering = False

        # requester state
        self.state = "idle"                    # idle | waiting | held
        self.req_ts = None
        self.granted = threading.Event()
        self.local_cs = threading.Lock()       # one bid at a time from this node

    # ------------------------------------------------------------------ messaging with clocks
    def local(self, text, **extra):
        L = self.clock.tick()
        self.events.write(L, "local", text, **extra)
        return L

    @staticmethod
    def payload(msg):
        body = {k: v for k, v in msg.items() if k not in ("type", "sender", "ts", "mid")}
        return f" {json.dumps(body)}" if body else ""

    def send(self, target, msg, expect_reply=False, timeout=2.0, quiet=False):
        """Stamp the message with the clock (C = C + 1, ts = C) and send it.
        Raises OSError if the target is unreachable."""
        L = self.clock.tick()
        msg = dict(msg, sender=self.id, ts=L, mid=f"{self.name}-{L}")
        if not quiet:
            self.events.write(L, "send", f"SEND {msg['type']:<11} -> node{target} [ts={L}]{self.payload(msg)}",
                              type=msg["type"], mid=msg["mid"], peer=target)
        reply = request(port_of(target), msg, expect_reply, timeout)
        if reply is not None and "ts" in reply:
            self.receive(reply, quiet)
        return reply

    def receive(self, msg, quiet=False):
        old, L = self.clock.update(msg["ts"])
        if not quiet:
            self.events.write(L, "recv",
                              f"RECV {msg['type']:<11} <- node{msg['sender']} [ts={msg['ts']}] "
                              f"clock max({old},{msg['ts']})+1={L}{self.payload(msg)}",
                              type=msg["type"], mid=msg.get("mid"), peer=msg["sender"])
        return L

    # ------------------------------------------------------------------ server
    def start(self):
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((HOST, self.port))
        self.server.listen()
        self.local(f"START {self.name} on port {self.port}, clock={self.clock.read()}, "
                   f"mutual exclusion {'ON (centralized, leader = coordinator)' if self.use_mutex else 'OFF (unsafe mode)'}")
        threading.Thread(target=self.accept_loop, daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        self.start_election("node started")

    def accept_loop(self):
        while self.running:
            try:
                conn, _ = self.server.accept()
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
                quiet = kind == "PING"
                from_node = "ts" in msg
                if from_node:
                    self.receive(msg, quiet)
                else:
                    self.local(f"CLIENT command {kind}{self.payload(msg)}")
                reply = self.dispatch(kind, msg)
                if reply is None:
                    return
                if from_node:                   # replies are messages too: stamp them
                    L = self.clock.tick()
                    reply = dict(reply, sender=self.id, ts=L, mid=f"{self.name}-{L}")
                    if not quiet:
                        self.events.write(L, "send",
                                          f"SEND {reply['type']:<11} -> node{msg['sender']} [ts={L}]{self.payload(reply)}",
                                          type=reply["type"], mid=reply["mid"], peer=msg["sender"])
                conn.sendall((json.dumps(reply) + "\n").encode())
        except (OSError, ValueError) as err:
            logging.warning(f"Error handling connection: {err}")

    def dispatch(self, kind, msg):
        sender = msg.get("sender")
        if kind == "PING":
            return {"type": "PONG", "leader": self.leader}
        if kind == "ELECTION":
            self.start_election(f"ELECTION received from lower node{sender}")
            return {"type": "OK"}
        if kind == "COORDINATOR":
            self.on_coordinator(sender)
            return {"type": "ACK"}
        if kind == "STATE_QUERY":
            with self.lock:
                return {"type": "STATE", "state": self.state, "req_ts": self.req_ts}
        if kind == "REQUEST":
            self.on_request(sender, msg["req_ts"])
        elif kind == "GRANT":
            self.on_grant(sender)
        elif kind == "RELEASE":
            self.on_release(sender)
            return {"type": "RELEASE_ACK"}      # acknowledged: a following REQUEST cannot overtake it
        elif kind == "CLIENT_STATUS":
            return self.status()
        elif kind == "CLIENT_BID":
            return {"type": "BID_RESULT", "node": self.name,
                    "results": self.do_bids(int(msg.get("count", 1)), int(msg.get("increment", 10)))}
        elif kind == "CLIENT_ELECTION":
            self.start_election("requested by client")
            return {"type": "OK", "node": self.name}
        elif kind == "CLIENT_CRASH":
            threading.Timer(0.2, self.crash).start()
            return {"type": "CRASHING", "node": self.name}
        else:
            logging.warning(f"Unknown message type: {kind}")
        return None

    def status(self):
        with self.coord_lock, self.lock:        # same lock order as everywhere else
            return {"type": "STATUS", "node": self.name, "clock": self.clock.read(),
                    "leader": self.leader, "electing": self.electing,
                    "state": self.state, "mutex": self.use_mutex,
                    "coordinator": {"holder": self.holder, "queue": self.ordered_queue()}
                    if self.leader == self.id else None}

    def crash(self):
        logging.warning(f"CRASH: {self.name} stops abruptly without telling anyone")
        os._exit(1)

    # ------------------------------------------------------------------ heartbeat / failure detection
    def heartbeat_loop(self):
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            leader = self.leader
            if leader is None:
                self.start_election("no leader known")
            elif leader != self.id:
                try:
                    self.send(leader, {"type": "PING"}, expect_reply=True, timeout=1.0, quiet=True)
                except OSError:
                    with self.lock:
                        if self.leader == leader:
                            self.leader = None
                    self.local(f"HEARTBEAT: leader node{leader} did not answer -> LEADER FAILURE detected")
                    self.start_election(f"leader node{leader} failed")
            else:
                self.check_holder()

    def check_holder(self):
        """As coordinator: if the node holding the lock has crashed, take the lock back."""
        holder = self.holder
        if holder is None or holder == self.id:
            return
        try:
            self.send(holder, {"type": "PING"}, expect_reply=True, timeout=1.0, quiet=True)
        except OSError:
            with self.coord_lock:
                if self.holder != holder:
                    return
                self.holder = None
                self.local(f"COORDINATOR: lock holder node{holder} crashed, lock taken back")
            self.grant_next()

    # ------------------------------------------------------------------ bully election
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
                self.local(f"ELECTION started ({reason}); sending ELECTION to higher nodes "
                           f"{['node%d' % h for h in higher]}")
                got_ok = False
                for h in higher:
                    try:
                        reply = self.send(h, {"type": "ELECTION"}, expect_reply=True, timeout=OK_TIMEOUT)
                        got_ok = got_ok or (reply or {}).get("type") == "OK"
                    except OSError:
                        self.local(f"ELECTION: node{h} did not answer (down)")
                if not got_ok:
                    self.become_leader()
                    return
                self.local("ELECTION: a higher node answered OK, it takes over; waiting for COORDINATOR")
                if self.coordinator_seen.wait(COORDINATOR_WAIT):
                    return
                reason = "OK received but no COORDINATOR arrived in time"
        finally:
            with self.lock:
                self.electing = False

    def become_leader(self):
        with self.coord_lock:                  # lock requests wait until recovery is done
            with self.lock:
                self.leader = self.id
            self.coordinator_seen.set()
            self.local(f"ELECTION WON: {self.name} is the LEADER and lock coordinator")
            for other in self.all_ids:
                if other < self.id:
                    try:                       # acknowledged, so every node knows the new leader
                        self.send(other, {"type": "COORDINATOR"}, expect_reply=True, timeout=2.0)
                    except OSError:
                        self.local(f"COORDINATOR: node{other} is down")
            self.recover()
        self.grant_next()

    def on_coordinator(self, sender):
        if sender < self.id:
            self.local(f"COORDINATOR from lower node{sender}: I have a higher id, starting election (bully)")
            self.start_election(f"lower node{sender} claimed leadership")
            return
        with self.coord_lock, self.lock:
            if self.leader == self.id and sender != self.id:
                self.holder, self.queue = None, {}
                self.local(f"STEP DOWN: node{sender} has a higher id and is now leader")
            self.leader = sender
        self.coordinator_seen.set()
        self.local(f"LEADER is now node{sender}")

    # ------------------------------------------------------------------ coordinator side of the mutex
    def ordered_queue(self):
        """The queue in Lamport order: smallest timestamp first, node id breaks ties."""
        return [{"node": n, "req_ts": t} for n, t in sorted(self.queue.items(), key=lambda x: (x[1], x[0]))]

    def queue_text(self):
        return "[" + ", ".join(f"node{q['node']}@{q['req_ts']}" for q in self.ordered_queue()) + "]"

    def recover(self):
        """A new coordinator does not know who holds the lock. Ask every node."""
        self.recovering = True
        self.holder, self.queue = None, {}
        with self.lock:
            if self.state == "held":
                self.holder = self.id
            elif self.state == "waiting":
                self.queue[self.id] = self.req_ts
        for other in self.all_ids:
            if other == self.id:
                continue
            try:
                st = self.send(other, {"type": "STATE_QUERY"}, expect_reply=True, timeout=1.0)
            except OSError:
                continue
            if st["state"] == "held":
                self.holder = other
            elif st["state"] == "waiting":
                self.queue[other] = st["req_ts"]
        self.recovering = False
        self.local(f"RECOVERY: lock state rebuilt: holder={'node%d' % self.holder if self.holder else None}, "
                   f"queue={self.queue_text()}")

    def on_request(self, sender, req_ts):
        with self.coord_lock:
            if self.leader != self.id:
                self.local(f"REQUEST from node{sender} ignored: I am not the coordinator")
                return
            if self.holder == sender:
                return
            self.queue[sender] = req_ts
            self.local(f"QUEUE: node{sender} wants the lock (req_ts={req_ts}); "
                       f"holder={'node%d' % self.holder if self.holder else None}, queue={self.queue_text()}")
        self.grant_next()

    def grant_next(self):
        with self.coord_lock:
            while self.leader == self.id and self.holder is None and self.queue and not self.recovering:
                nid = min(self.queue, key=lambda n: (self.queue[n], n))
                ts = self.queue.pop(nid)
                self.holder = nid
                self.local(f"GRANT decision: node{nid} has the smallest (req_ts, id) = ({ts}, {nid}); "
                           f"still waiting: {self.queue_text()}")
                try:
                    self.send(nid, {"type": "GRANT", "req_ts": ts})
                    return
                except OSError:
                    self.holder = None
                    self.local(f"GRANT to node{nid} failed (node down), trying the next one")

    def on_release(self, sender):
        with self.coord_lock:
            if self.leader != self.id:
                self.local(f"RELEASE from node{sender} ignored: I am not the coordinator")
                return
            self.queue.pop(sender, None)
            if self.holder == sender:
                self.holder = None
                self.local(f"RELEASE: node{sender} left the critical section; resource free")
        self.grant_next()

    # ------------------------------------------------------------------ requester side of the mutex
    def on_grant(self, sender):
        with self.lock:
            if self.state == "waiting" and sender == self.leader:
                self.state = "held"
                self.granted.set()
                return
        self.local(f"GRANT from node{sender} is stale (state={self.state}, leader=node{self.leader}); returning it")
        try:
            self.send(sender, {"type": "RELEASE"}, expect_reply=True, timeout=10.0)
        except OSError:
            pass

    def acquire(self):
        if not self.use_mutex:
            self.local("ACQUIRE skipped: mutual exclusion is DISABLED (unsafe mode)")
            return True
        with self.lock:
            self.granted.clear()
            self.state = "waiting"
            self.req_ts = self.clock.tick()            # the request's Lamport timestamp
            req_ts = self.req_ts
        self.events.write(req_ts, "local", f"WANT critical section (request timestamp {req_ts})")
        sent_to = None
        deadline = time.time() + ACQUIRE_TIMEOUT
        while not self.granted.is_set():
            leader = self.leader
            if leader is not None and leader != sent_to:
                try:                                    # re-sent with the SAME timestamp after a failover
                    self.send(leader, {"type": "REQUEST", "req_ts": req_ts})
                    sent_to = leader
                except OSError:
                    self.local(f"REQUEST: leader node{leader} unreachable")
                    with self.lock:
                        if self.leader == leader:
                            self.leader = None
                    self.start_election(f"leader node{leader} unreachable")
            if time.time() > deadline:
                with self.lock:
                    self.state, self.req_ts = "idle", None
                self.local("ACQUIRE timed out")
                return False
            self.granted.wait(0.2)
        self.local(f"LOCK GRANTED by node{self.leader} (request timestamp {req_ts})")
        return True

    def release(self):
        if not self.use_mutex:
            return
        with self.lock:
            self.state, self.req_ts = "idle", None
            self.granted.clear()
            leader = self.leader
        if leader is None:
            return
        try:
            self.send(leader, {"type": "RELEASE"}, expect_reply=True, timeout=10.0)
        except OSError:
            self.local(f"RELEASE: leader node{leader} unreachable; the new leader will see me idle")

    # ------------------------------------------------------------------ using the shared resource
    def do_bids(self, count, increment):
        results = []
        with self.local_cs:
            for _ in range(count):
                if not self.acquire():
                    results.append({"status": "timeout"})
                    continue
                try:
                    L = self.local(f"ENTER critical section: raising the bid on the shared item by {increment}")
                    old, new, conflict = shared_resource.raise_bid(self.name, increment, self.hold_time, L)
                    note = f"  !! CONFLICT: {conflict} was inside at the same time" if conflict else ""
                    self.local(f"EXIT critical section: price {old} -> {new}{note}")
                    results.append({"status": "ok", "old": old, "new": new, "conflict": conflict})
                finally:
                    self.release()
        return results

    # ------------------------------------------------------------------ interactive shell
    def shell(self):
        help_text = "commands: status | bid [count] | election | crash | quit"
        print(help_text)
        while self.running:
            try:
                parts = input().split()
            except EOFError:
                return
            if not parts:
                continue
            cmd = parts[0].lower()
            try:
                if cmd == "status":
                    print(json.dumps(self.status(), indent=2))
                elif cmd == "bid":
                    print(self.do_bids(int(parts[1]) if len(parts) > 1 else 1, 10))
                elif cmd == "election":
                    self.start_election("requested from shell")
                elif cmd == "crash":
                    self.crash()
                elif cmd == "quit":
                    os._exit(0)
                else:
                    print(help_text)
            except ValueError:
                print(help_text)


def main():
    parser = argparse.ArgumentParser(description="Coordination node (Lamport clock, bully election, mutex)")
    parser.add_argument("id", type=int, help="node id (1..N); node i listens on port 8000+i")
    parser.add_argument("--nodes", type=int, default=DEFAULT_NODES, help="number of nodes in the system")
    parser.add_argument("--hold", type=float, default=DEFAULT_HOLD, help="seconds spent in the critical section")
    parser.add_argument("--no-mutex", action="store_true", help="unsafe mode: no locking (shows the conflicts)")
    args = parser.parse_args()

    name = f"node{args.id}"
    setup_logging(name.upper())
    os.makedirs("logs", exist_ok=True)
    handler = logging.FileHandler(os.path.join("logs", f"{name}.log"))
    handler.setFormatter(logging.Formatter(f"%(asctime)s [{name.upper()}] %(message)s"))
    logging.getLogger().addHandler(handler)

    node = Node(args.id, args.nodes, args.hold, not args.no_mutex)
    node.start()
    if sys.stdin.isatty():
        threading.Thread(target=node.shell, daemon=True).start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        os._exit(0)


if __name__ == "__main__":
    main()
