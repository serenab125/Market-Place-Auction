"""Peer node for the P2P auction overlay (Milestone 3).

Every peer is both a client and a server. It
  * keeps a neighbor table (the overlay links) and a table of the auction items it hosts,
  * joins the overlay through any running peer (bootstrap) and leaves gracefully or crashes,
  * floods LOOKUP requests (with a TTL and duplicate suppression) and routes RESPONSEs
    back along the reverse path,
  * detects dead neighbors with a heartbeat and repairs the overlay when it can.

Usage:
    python peer.py <name> <port> [--join <port>] [--max-neighbors N] [--ttl N]
                   [--item id:name:price ...]
    e.g. python peer.py peer1 7001
         python peer.py peer2 7002 --join 7001

Every message is one JSON object followed by a newline (same format as Milestone 2).
"""

import argparse
import json
import logging
import os
import socket
import sys
import threading
import time
import uuid

from messages import setup_logging, HOST

DEFAULT_TTL = 3             # max hops a lookup may travel
LOOKUP_TIMEOUT = 3.0        # seconds the origin waits for responses
RESPONSE_GRACE = 0.5        # after the first response, wait this long for more
HEARTBEAT_INTERVAL = 2.0    # seconds between pings to each neighbor
MIN_NEIGHBORS = 1           # below this the peer tries to reconnect to known peers
DEFAULT_MAX_NEIGHBORS = 3   # how many links a joining peer creates (3 = full mesh of 4)

# Items each demo peer hosts by default (id, name, starting price)
SEED_ITEMS = {
    "peer1": [("item-101", "Vintage Guitar", 100), ("item-102", "Acoustic Amplifier", 60)],
    "peer2": [("item-201", "Antique Clock", 80)],
    "peer3": [("item-301", "Rare Painting", 500)],
    "peer4": [("item-401", "Signed Baseball", 120), ("item-402", "Vintage Camera", 90)],
}


def request(port, message, expect_reply=False, timeout=2.0):
    """Open a connection, send one JSON message, optionally read one JSON reply.
    Raises OSError / ValueError if the peer is unreachable or answers garbage."""
    with socket.create_connection((HOST, port), timeout=timeout) as sock:
        sock.sendall((json.dumps(message) + "\n").encode())
        if not expect_reply:
            return None
        line = sock.makefile("rb").readline()
        if not line:
            raise OSError("connection closed without a reply")
        return json.loads(line.decode())


class Peer:
    def __init__(self, name, port, items, max_neighbors=DEFAULT_MAX_NEIGHBORS,
                 ttl=DEFAULT_TTL, lookup_timeout=LOOKUP_TIMEOUT):
        self.name = name
        self.port = port
        self.max_neighbors = max_neighbors
        self.ttl = ttl
        self.lookup_timeout = lookup_timeout

        self.items = {i: {"id": i, "name": n, "price": p} for i, n, p in items}
        self.neighbors = {}      # name -> port   (current overlay links)
        self.known = {}          # name -> port   (peers heard about; used for repair)
        self.seen = {}           # request id -> sender dict (reverse path) or None if mine
        self.pending = {}        # request id -> list of responses for my own lookups
        self.lock = threading.RLock()
        self.running = True
        self.stopped = threading.Event()
        self.server = None

    # ------------------------------------------------------------------ helpers
    def me(self):
        return {"name": self.name, "port": self.port}

    def neighbor_names(self):
        with self.lock:
            return sorted(self.neighbors)

    def send_to(self, name, port, message, expect_reply=False):
        """Send to one peer. On failure the peer is treated as gone."""
        logging.info(f"SEND  -> {name} ({port}): {message['type']} {json.dumps(message)}")
        try:
            return request(port, message, expect_reply)
        except (OSError, ValueError) as err:
            logging.warning(f"Could not reach {name} (port {port}): {err}")
            self.drop(name, "unreachable")
            return None

    def add_neighbor(self, name, port):
        if name == self.name:
            return
        with self.lock:
            new = name not in self.neighbors
            self.neighbors[name] = port
            self.known[name] = port
        if new:
            logging.info(f"NEIGHBOR ADDED: {name} ({port}). Neighbors now: {self.neighbor_names()}")

    def drop(self, name, reason):
        """Remove a neighbor (it left, crashed or is unreachable), then try to repair."""
        with self.lock:
            removed = self.neighbors.pop(name, None)
            if reason != "left":
                self.known.pop(name, None)
        if removed is not None:
            logging.warning(f"NEIGHBOR REMOVED: {name} ({reason}). Neighbors now: {self.neighbor_names()}")
            self.repair()

    def repair(self):
        """If the peer has too few links, reconnect to peers it has heard about."""
        with self.lock:
            if len(self.neighbors) >= MIN_NEIGHBORS:
                return
            candidates = [(n, p) for n, p in self.known.items() if n not in self.neighbors]
        for name, port in candidates:
            logging.info(f"REPAIR: only {len(self.neighbors)} neighbor(s); trying to link to {name} ({port})")
            msg = {"type": "JOIN", "sender": self.me()}
            logging.info(f"SEND  -> {name} ({port}): JOIN {json.dumps(msg)}")
            try:
                reply = request(port, msg, expect_reply=True)
                self.add_neighbor(reply["sender"]["name"], port)
            except (OSError, ValueError, KeyError):
                logging.warning(f"REPAIR: {name} ({port}) is not reachable, forgetting it")
                with self.lock:
                    self.known.pop(name, None)
                continue
            if len(self.neighbors) >= MIN_NEIGHBORS:
                return

    # --------------------------------------------------------------- start / join / leave
    def start(self):
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((HOST, self.port))
        self.server.listen()
        logging.info(f"Peer {self.name} listening on port {self.port}; hosting {list(self.items.values())}")
        threading.Thread(target=self.accept_loop, daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()

    def join(self, bootstrap_port):
        """JOIN protocol: ask any peer for its neighbor list, then link to it and to
        up to (max_neighbors - 1) of its neighbors."""
        logging.info(f"JOIN: contacting bootstrap peer on port {bootstrap_port}")
        msg = {"type": "JOIN", "sender": self.me()}
        logging.info(f"SEND  -> bootstrap ({bootstrap_port}): JOIN {json.dumps(msg)}")
        try:
            ack = request(bootstrap_port, msg, expect_reply=True)
        except (OSError, ValueError) as err:
            logging.error(f"JOIN failed: bootstrap peer on port {bootstrap_port} unreachable ({err})")
            sys.exit(1)
        logging.info(f"RECV  <- {ack['sender']['name']} ({bootstrap_port}): JOIN_ACK {json.dumps(ack)}")
        self.add_neighbor(ack["sender"]["name"], bootstrap_port)

        others = [p for p in ack["neighbors"] if p["name"] != self.name]
        for p in others:
            self.known[p["name"]] = p["port"]
        for p in others[:max(0, self.max_neighbors - 1)]:
            reply = self.send_to(p["name"], p["port"], {"type": "JOIN", "sender": self.me()}, expect_reply=True)
            if reply:
                self.add_neighbor(p["name"], p["port"])
        logging.info(f"JOIN complete. Neighbors: {self.neighbor_names()}")

    def leave(self):
        """Graceful LEAVE: tell every neighbor (and hand over our neighbor list so they
        can reconnect to each other), then stop."""
        with self.lock:
            targets = dict(self.neighbors)
        logging.info(f"LEAVE: notifying neighbors {sorted(targets)}")
        for name, port in targets.items():
            handover = [{"name": n, "port": p} for n, p in targets.items() if n != name]
            self.send_to(name, port, {"type": "LEAVE", "sender": self.me(), "neighbors": handover})
        with self.lock:
            self.neighbors.clear()
        self.running = False
        try:
            self.server.close()
        except OSError:
            pass
        logging.info(f"Peer {self.name} has left the network")
        self.stopped.set()

    def crash(self):
        logging.warning(f"CRASH: {self.name} stops abruptly without telling anyone")
        os._exit(1)

    # ------------------------------------------------------------------ server side
    def accept_loop(self):
        while self.running:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()

    def heartbeat_loop(self):
        """Ping every neighbor; a neighbor that does not answer is considered failed."""
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            with self.lock:
                current = dict(self.neighbors)
            for name, port in current.items():
                try:
                    request(port, {"type": "PING", "sender": self.me()}, expect_reply=True, timeout=1.0)
                except (OSError, ValueError):
                    logging.warning(f"HEARTBEAT: {name} ({port}) did not answer, peer failure detected")
                    self.drop(name, "failed")

    def handle(self, conn):
        try:
            with conn:
                conn.settimeout(5)
                line = conn.makefile("rb").readline()
                if not line:
                    return
                msg = json.loads(line.decode())
                kind = msg.get("type")
                sender = msg.get("sender") or {"name": "client", "port": None}
                if kind != "PING":
                    logging.info(f"RECV  <- {sender['name']} ({sender['port']}): {kind} {json.dumps(msg)}")
                if sender["port"] is not None and sender["name"] != self.name:
                    with self.lock:
                        self.known.setdefault(sender["name"], sender["port"])
                reply = self.dispatch(kind, msg, sender)
                if reply is not None:
                    if kind != "PING":
                        logging.info(f"SEND  -> {sender['name']} ({sender['port']}): {reply['type']} {json.dumps(reply)}")
                    conn.sendall((json.dumps(reply) + "\n").encode())
        except (OSError, ValueError) as err:
            logging.warning(f"Error handling connection: {err}")

    def dispatch(self, kind, msg, sender):
        if kind == "JOIN":
            return self.on_join(sender)
        if kind == "LEAVE":
            self.on_leave(sender, msg.get("neighbors", []))
        elif kind == "PING":
            return {"type": "PONG", "sender": self.me()}
        elif kind == "LOOKUP":
            self.on_lookup(msg["request"], sender)
        elif kind == "RESPONSE":
            self.on_response(msg)
        elif kind == "BID":
            return self.on_bid(msg)
        elif kind == "CLIENT_LOOKUP":
            results = self.lookup(msg["query"], msg.get("ttl", self.ttl))
            return {"type": "LOOKUP_RESULT", "sender": self.me(), "query": msg["query"], "results": results}
        elif kind == "CLIENT_STATUS":
            return {"type": "STATUS", "sender": self.me(), "neighbors": self.neighbor_names(),
                    "known": sorted(self.known), "items": list(self.items.values())}
        elif kind == "CLIENT_BID":
            return {"type": "BID_RESULT", "sender": self.me(),
                    **self.place_bid(msg["item_id"], msg["amount"], msg.get("bidder", "client"))}
        elif kind == "CLIENT_ADD":
            self.add_item(msg["item_id"], msg["name"], msg["price"])
            return {"type": "ADDED", "sender": self.me()}
        elif kind == "CLIENT_LEAVE":
            threading.Thread(target=self.leave, daemon=True).start()
            return {"type": "LEAVING", "sender": self.me()}
        else:
            logging.warning(f"Unknown message type: {kind}")
        return None

    # ------------------------------------------------------------------ join / leave handlers
    def on_join(self, sender):
        with self.lock:
            others = [{"name": n, "port": p} for n, p in self.neighbors.items() if n != sender["name"]]
        self.add_neighbor(sender["name"], sender["port"])
        return {"type": "JOIN_ACK", "sender": self.me(), "neighbors": others}

    def on_leave(self, sender, handover):
        logging.info(f"LEAVE received: {sender['name']} is leaving the network")
        with self.lock:
            for p in handover:
                if p["name"] != self.name:
                    self.known.setdefault(p["name"], p["port"])
        self.drop(sender["name"], "left")

    # ------------------------------------------------------------------ resources
    def add_item(self, item_id, name, price):
        with self.lock:
            self.items[item_id] = {"id": item_id, "name": name, "price": price}
        logging.info(f"Now hosting item {self.items[item_id]}")

    def local_search(self, query):
        """Query is an item id (exact) or a keyword (substring of the item name)."""
        q = query.lower()
        with self.lock:
            return [dict(i) for i in self.items.values()
                    if q == i["id"].lower() or q in i["name"].lower()]

    # ------------------------------------------------------------------ lookup (flooding)
    def lookup(self, query, ttl=None):
        """Origin side. 1) local check 2) flood to neighbors 3) wait for responses (timeout)."""
        ttl = self.ttl if ttl is None else ttl
        local = self.local_search(query)
        if local:
            logging.info(f"LOOKUP '{query}': found locally {local}")
            return [{"owner": self.name, "port": self.port, "items": local, "path": [self.name]}]

        rid = uuid.uuid4().hex[:8]
        req = {"id": rid, "origin": self.me(), "query": query, "ttl": ttl, "path": [self.name]}
        with self.lock:
            self.seen[rid] = None
            self.pending[rid] = []
            targets = dict(self.neighbors)
        logging.info(f"LOOKUP '{query}' (id {rid}, ttl {ttl}): not local, flooding to {sorted(targets)}")
        for name, port in targets.items():
            self.send_to(name, port, {"type": "LOOKUP", "sender": self.me(), "request": req})

        start = time.time()
        first = None
        while time.time() - start < self.lookup_timeout:
            with self.lock:
                got = len(self.pending[rid])
            if got and first is None:
                first = time.time()
            if first is not None and time.time() - first >= RESPONSE_GRACE:
                break
            time.sleep(0.05)

        with self.lock:
            results = self.pending.pop(rid)
        if results:
            for r in results:
                logging.info(f"LOOKUP RESULT: {r['items']} at {r['owner']} (port {r['port']}), "
                             f"route {' -> '.join(r['path'])}")
        else:
            logging.warning(f"LOOKUP TIMEOUT: no peer answered for '{query}' (id {rid}); "
                            f"the resource may be unavailable or out of TTL range")
        return results

    def on_lookup(self, req, sender):
        """Intermediate side (follows the pseudocode in the report)."""
        rid = req["id"]
        with self.lock:
            if rid in self.seen:
                logging.info(f"LOOKUP {rid}: duplicate from {sender['name']}, dropped")
                return
            self.seen[rid] = sender
        matches = self.local_search(req["query"])
        if matches:
            logging.info(f"LOOKUP {rid}: '{req['query']}' found here, replying via {sender['name']}")
            self.send_to(sender["name"], sender["port"], {
                "type": "RESPONSE", "sender": self.me(), "id": rid, "owner": self.name,
                "port": self.port, "items": matches, "path": req["path"] + [self.name]})
            return
        req = dict(req, ttl=req["ttl"] - 1, path=req["path"] + [self.name])
        if req["ttl"] <= 0:
            logging.info(f"LOOKUP {rid}: TTL expired, not forwarded")
            return
        with self.lock:
            targets = {n: p for n, p in self.neighbors.items()
                       if n != sender["name"] and n != req["origin"]["name"]}
        logging.info(f"LOOKUP {rid}: not found here, forwarding (ttl {req['ttl']}) to {sorted(targets)}")
        for name, port in targets.items():
            self.send_to(name, port, {"type": "LOOKUP", "sender": self.me(), "request": req})

    def on_response(self, msg):
        rid = msg["id"]
        with self.lock:
            if rid in self.pending:
                self.pending[rid].append({k: msg[k] for k in ("owner", "port", "items", "path")})
                return
            back = self.seen.get(rid)
        if back is None:
            logging.warning(f"RESPONSE {rid}: no reverse path known, dropped")
            return
        logging.info(f"RESPONSE {rid}: relaying back to {back['name']}")
        self.send_to(back["name"], back["port"], dict(msg, sender=self.me()))

    # ------------------------------------------------------------------ bidding on a discovered item
    def place_bid(self, item_id, amount, bidder):
        """Discover the owner with a lookup, then bid on it directly."""
        results = self.lookup(item_id)
        results = [r for r in results if any(i["id"].lower() == item_id.lower() for i in r["items"])]
        if not results:
            return {"status": "not_found", "item_id": item_id}
        owner = results[0]
        if owner["owner"] == self.name:
            return self.on_bid({"item_id": item_id, "amount": amount, "bidder": bidder})
        reply = self.send_to(owner["owner"], owner["port"],
                             {"type": "BID", "sender": self.me(), "item_id": item_id,
                              "amount": amount, "bidder": bidder}, expect_reply=True)
        return reply or {"status": "owner_unreachable", "item_id": item_id}

    def on_bid(self, msg):
        with self.lock:
            item = next((i for i in self.items.values() if i["id"].lower() == msg["item_id"].lower()), None)
            if item is None:
                return {"type": "BID_RESULT", "status": "not_found", "item_id": msg["item_id"]}
            if msg["amount"] > item["price"]:
                item["price"] = msg["amount"]
                status = "accepted"
            else:
                status = "rejected"
            result = {"type": "BID_RESULT", "status": status, "item": item["name"],
                      "price": item["price"], "owner": self.name}
        logging.info(f"BID by {msg['bidder']} on {item['name']} for {msg['amount']}: {status}")
        return result

    # ------------------------------------------------------------------ interactive shell
    def shell(self):
        help_text = ("commands: peers | items | lookup <query> | bid <item_id> <amount> | "
                     "add <id> <name> <price> | leave | crash | help")
        print(help_text)
        while self.running:
            try:
                line = input()
            except EOFError:
                return
            parts = line.split()
            if not parts:
                continue
            cmd, args = parts[0].lower(), parts[1:]
            try:
                if cmd == "peers":
                    print(f"neighbors: {self.neighbors}\nknown: {self.known}")
                elif cmd == "items":
                    print(list(self.items.values()))
                elif cmd == "lookup" and args:
                    print(self.lookup(" ".join(args)))
                elif cmd == "bid" and len(args) == 2:
                    print(self.place_bid(args[0], int(args[1]), self.name))
                elif cmd == "add" and len(args) >= 3:
                    self.add_item(args[0], " ".join(args[1:-1]), int(args[-1]))
                elif cmd == "leave":
                    self.leave()
                    return
                elif cmd == "crash":
                    self.crash()
                else:
                    print(help_text)
            except ValueError:
                print(help_text)


def main():
    parser = argparse.ArgumentParser(description="P2P auction peer")
    parser.add_argument("name")
    parser.add_argument("port", type=int)
    parser.add_argument("--join", type=int, metavar="PORT", help="port of any running peer to join through")
    parser.add_argument("--max-neighbors", type=int, default=DEFAULT_MAX_NEIGHBORS,
                        help="links created when joining (3 = full mesh with 4 peers, 1 = chain)")
    parser.add_argument("--ttl", type=int, default=DEFAULT_TTL, help="default TTL of lookups started here")
    parser.add_argument("--lookup-timeout", type=float, default=LOOKUP_TIMEOUT)
    parser.add_argument("--item", action="append", metavar="ID:NAME:PRICE",
                        help="item hosted by this peer (repeatable; replaces the defaults)")
    args = parser.parse_args()

    setup_logging(args.name.upper())
    os.makedirs("logs", exist_ok=True)
    file_handler = logging.FileHandler(os.path.join("logs", f"{args.name}.log"))
    file_handler.setFormatter(logging.Formatter(f"%(asctime)s [{args.name.upper()}] %(message)s"))
    logging.getLogger().addHandler(file_handler)

    if args.item:
        items = [(i, n, int(p)) for i, n, p in (s.split(":") for s in args.item)]
    else:
        items = SEED_ITEMS.get(args.name, [])

    peer = Peer(args.name, args.port, items, args.max_neighbors, args.ttl, args.lookup_timeout)
    peer.start()
    if args.join:
        peer.join(args.join)

    if sys.stdin.isatty():
        threading.Thread(target=peer.shell, daemon=True).start()
    try:
        while not peer.stopped.is_set():
            peer.stopped.wait(0.2)
    except KeyboardInterrupt:
        peer.leave()


if __name__ == "__main__":
    main()
