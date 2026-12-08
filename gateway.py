"""Gateway (Milestone 5): the single entry point for users of the complete system.

For a bid it runs the main workflow across all services:
  1. DISCOVERY  - asks the P2P overlay (Milestone 3) which seller peer lists the item,
  2. TRANSACTION- sends the bid to the PRIMARY replica of the auction ledger (Milestone 5),
                  which orders it (Lamport time, Milestone 4) and replicates it,
  3. the primary then publishes the result on the pub-sub broker (messaging.py, Milestone 2).

Fault tolerance on the client side:
  * the gateway finds the current primary by asking the replicas; if the primary does not
    answer or says it is no longer primary, the gateway asks again and RETRIES the same
    transaction (same transaction id) on the new primary -> failover, no double bids,
  * reads fall back to any live backup replica when the primary is down,
  * lookups try the next P2P peer when a peer is down.

Usage:
    python gateway.py [--port 5010]
"""

import argparse
import json
import logging
import threading
import time
import uuid

from messaging import setup_logging, request, listen, shutdown_soon

GATEWAY_PORT = 5010
REPLICA_PORTS = {1: 9001, 2: 9002, 3: 9003}
PEER_PORTS = [7001, 7002, 7003, 7004]
RETRY_FOR = 20.0            # seconds the gateway keeps retrying a transaction during a failover
RETRY_PAUSE = 0.5


class Gateway:
    def __init__(self, port):
        self.port = port
        self.primary = None
        self.lock = threading.Lock()

    # ------------------------------------------------------------------ replicas
    def find_primary(self):
        """Ask every replica who the leader is; return the id of a primary that is ready."""
        for rid, port in REPLICA_PORTS.items():
            try:
                st = request(port, {"type": "CLIENT_STATUS"}, expect_reply=True, timeout=1.0)
            except (OSError, ValueError):
                continue
            if st.get("role") == "primary":
                return rid
            leader = st.get("leader")
            if leader in REPLICA_PORTS:
                try:
                    lst = request(REPLICA_PORTS[leader], {"type": "CLIENT_STATUS"}, expect_reply=True, timeout=1.0)
                    if lst.get("role") == "primary":
                        return leader
                except (OSError, ValueError):
                    pass
        return None

    def transaction(self, op, args, txn_id=None):
        """Send one transaction to the primary, with failover and retry (same txn id)."""
        txn_id = txn_id or uuid.uuid4().hex[:8]
        deadline = time.time() + RETRY_FOR
        attempt = 0
        while True:
            attempt += 1
            primary = self.primary or self.find_primary()
            if primary is None:
                logging.warning(f"TXN {txn_id}: no primary available (election in progress?), retrying")
            else:
                msg = {"type": "CLIENT_TXN", "txn_id": txn_id, "op": op, "args": args}
                logging.info(f"TXN {txn_id} attempt {attempt}: {op} {json.dumps(args)} -> primary replica{primary}")
                try:
                    reply = request(REPLICA_PORTS[primary], msg, expect_reply=True, timeout=10.0)
                    if reply["status"] != "not_primary":
                        self.primary = primary
                        logging.info(f"TXN {txn_id}: {reply['status']} by replica{primary}"
                                     f"{' (duplicate: stored result returned)' if reply.get('duplicate') else ''}")
                        reply["txn_id"], reply["attempts"] = txn_id, attempt
                        return reply
                    logging.warning(f"TXN {txn_id}: replica{primary} is not the primary any more, looking again")
                except (OSError, ValueError) as err:
                    logging.warning(f"TXN {txn_id}: primary replica{primary} failed ({err}) -> FAILOVER, "
                                    f"retrying with the same transaction id")
            self.primary = None
            if time.time() > deadline:
                return {"status": "unavailable", "reason": "no primary answered", "txn_id": txn_id,
                        "attempts": attempt}
            time.sleep(RETRY_PAUSE)

    def read(self):
        """Read the ledger from the primary; if it is down, from any live backup."""
        order = ([self.primary] if self.primary else []) + [r for r in REPLICA_PORTS if r != self.primary]
        for rid in order:
            try:
                data = request(REPLICA_PORTS[rid], {"type": "CLIENT_READ"}, expect_reply=True, timeout=2.0)
                if rid != self.primary:
                    logging.info(f"READ served by replica{rid} ({data['role']})")
                return data
            except (OSError, ValueError):
                logging.warning(f"READ: replica{rid} unreachable, trying the next replica")
        return {"status": "unavailable", "reason": "no replica reachable"}

    # ------------------------------------------------------------------ P2P discovery
    def lookup(self, query):
        for port in PEER_PORTS:
            try:
                reply = request(port, {"type": "CLIENT_LOOKUP", "query": query}, expect_reply=True, timeout=10.0)
                logging.info(f"LOOKUP '{query}' via peer on port {port}: "
                             f"{[(r['owner'], [i['id'] for i in r['items']]) for r in reply['results']]}")
                return {"status": "ok", "via_port": port, "results": reply["results"]}
            except (OSError, ValueError):
                logging.warning(f"LOOKUP: peer on port {port} unreachable, trying the next peer")
        return {"status": "unavailable", "reason": "no P2P peer reachable", "results": []}

    # ------------------------------------------------------------------ user operations
    def bid(self, item_id, bidder, amount):
        logging.info(f"BID {bidder} {amount} on {item_id}: step 1 - discover the item on the P2P network")
        found = self.lookup(item_id)
        listing = None
        for r in found["results"]:
            for i in r["items"]:
                if i["id"].lower() == item_id.lower():
                    listing = {"name": i["name"], "price": i["price"], "seller": r["owner"]}
                    route = " -> ".join(r["path"])
        if listing is None:
            logging.warning(f"BID on {item_id}: no seller peer lists it -> not found")
            return {"status": "not_found", "item_id": item_id, "reason": "no seller on the P2P network lists it"}
        logging.info(f"BID on {item_id}: seller {listing['seller']} found (route {route}); "
                     f"step 2 - transaction on the replicated ledger")
        result = self.transaction("bid", {"item_id": item_id, "bidder": bidder, "amount": amount, "listing": listing})
        result["seller"], result["discovery_route"] = listing["seller"], route
        return result

    def handle(self, conn):
        try:
            with conn:
                conn.settimeout(60)
                line = conn.makefile("rb").readline()
                if not line:
                    return
                msg = json.loads(line.decode())
                kind = msg.get("type")
                logging.info(f"RECV from client: {json.dumps(msg)}")
                if kind == "BID":
                    reply = self.bid(msg["item_id"], msg["bidder"], int(msg["amount"]))
                elif kind == "CLOSE":
                    reply = self.transaction("close", {"item_id": msg["item_id"]})
                elif kind == "DEPOSIT":
                    reply = self.transaction("deposit", {"user": msg["user"], "amount": int(msg["amount"])})
                elif kind == "LOOKUP":
                    reply = self.lookup(msg["query"])
                elif kind == "READ":
                    reply = self.read()
                elif kind == "SHUTDOWN":
                    reply = {"status": "bye"}
                    shutdown_soon()
                elif kind == "TXN":                      # raw transaction with a given id (retry tests)
                    reply = self.transaction(msg["op"], msg["args"], msg.get("txn_id"))
                else:
                    reply = {"status": "error", "reason": f"unknown request {kind}"}
                logging.info(f"SEND to client: {json.dumps(reply)[:400]}")
                conn.sendall((json.dumps(reply) + "\n").encode())
        except (OSError, ValueError, KeyError) as err:
            logging.warning(f"Error handling client: {err}")

    def serve(self):
        server = listen(self.port)
        logging.info(f"Gateway listening on port {self.port}; replicas {REPLICA_PORTS}, peers {PEER_PORTS}")
        while True:
            conn, _ = server.accept()
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=GATEWAY_PORT)
    args = parser.parse_args()
    setup_logging("GATEWAY", "gateway.log")
    Gateway(args.port).serve()


if __name__ == "__main__":
    main()
