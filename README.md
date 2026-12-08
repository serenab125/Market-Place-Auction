# Online Auction – Milestone 5: Replication, Transactions and Fault Tolerance (Final System)

Python processes that talk over TCP sockets using newline-delimited JSON messages. Only the Python standard library is used.

This final version completes the distributed auction and marketplace system:

* The auction ledger (items, bids, wallets) is **replicated** on 3 replicas using **primary-backup with a majority quorum**.
* Bid placement and checkout run as **all-or-nothing transactions**.
* Failed replicas and peers are **detected**. The system **fails over** to a new primary, **retries without double-applying** a transaction, and **recovers** restarted replicas.
* One **gateway** joins the work of every milestone into one user workflow.

## Required software
Python 3.8 or newer. Works on Windows, macOS and Linux. All services run on `localhost`.

On Windows, if `python` opens the Microsoft Store or says "Python was not found", use the Python launcher `py` instead (for example `py client.py demo`). Or reinstall Python from python.org with "Add python.exe to PATH" ticked.

## Installing dependencies
None. `pip install` is not needed.

## Files
| File | Milestone | What it contains |
|---|---|---|
| `messaging.py` | 2 | Message format (JSON marshalling), request-reply helper, logging, **pub-sub broker** and **subscriber** |
| `peer.py` | 3 | **P2P peer**: mesh overlay, join/leave, flooding lookup with TTL, heartbeat, overlay repair. Each peer is a seller hosting item listings |
| `replica.py` | 4 + 5 | **Replica**: Lamport clock, Bully election, heartbeat, the auction ledger and its transactions, primary-backup replication, recovery |
| `gateway.py` | 5 | **Gateway**: entry point for users. Runs the workflow, finds the primary, fails over and retries, reads from backups |
| `client.py` | 5 | **User client**, plus `start` (launches every service) and `demo` (runs every test with PASS/FAIL) |

## Complete system architecture

```
                         client.py  (user)
                               |
                               v
                    +----------------------+
                    |      gateway.py      |  port 5010
                    +----------------------+
        1. discover item  |              | 2. transaction (bid / close / deposit)
                          v              v
   P2P overlay: peer.py            Replicated auction ledger: replica.py
   +-------+     +-------+          +-----------+  REPLICATE  +-----------+
   | peer1 |-----| peer2 |          | replica3  |------------>| replica2  |
   | 7001  |  X  | 7002  |          | PRIMARY   |------------>| backup    |
   +-------+     +-------+          | 9003      |       \     | 9002      |
       |    \   /    |              +-----------+        \    +-----------+
   +-------+     +-------+                |               \-->+-----------+
   | peer3 |-----| peer4 |                |                   | replica1  |
   | 7003  |     | 7004  |                |                   | backup    |
   +-------+     +-------+                |                   | 9001      |
   sellers host item listings             |                   +-----------+
   (full mesh, flooding lookup)           |  Lamport clocks, Bully election, heartbeats
                          3. publish      v
                    +----------------------+        +---------------+
                    | messaging.py broker  |------->|  subscriber   |
                    | port 5003 (pub-sub)  |        | notifications |
                    +----------------------+        +---------------+
```

### Main user workflow (one bid)
1. The user runs `python client.py bid item-101 150 alice`. The request goes to the **gateway**.
2. **Discovery (P2P):** the gateway asks a peer to look up `item-101`. The lookup floods the overlay and returns the seller (`peer1`) and the listing.
3. **Transaction:** the gateway sends the bid, with a new transaction id, to the **primary replica**.
4. The primary **checks every step** of the bid. It gives the bid the next sequence number and a Lamport timestamp, then **replicates** it to the backups.
5. Once a **majority** of replicas have the bid, the primary **commits** it and answers.
6. The primary **publishes** `new_high_bid` on the broker, and the **subscriber** prints a notification.

## Start each service manually (one terminal each)
    python messaging.py broker
    python messaging.py subscriber subscriber1
    python peer.py peer1 7001
    python peer.py peer2 7002 --join 7001
    python peer.py peer3 7003 --join 7001
    python peer.py peer4 7004 --join 7002
    python replica.py 1
    python replica.py 2
    python replica.py 3
    python gateway.py

Or start everything with one command (output goes to `logs/<service>.out`; add `--show` to print it in the terminal):

    python client.py start

Stop everything (also services left running by an earlier run or another terminal):

    python client.py stop

`client.py start` and `client.py demo` run `stop` first, so a new run never mixes with an old one.

Replicas save their data in `data/replicaN.json`. `client.py start` clears `data/` and `logs/` at start unless you pass `--keep-data`. To start one replica from the seed data, use `python replica.py 1 --fresh`.

### Client commands (another terminal)
    python client.py lookup vintage              # P2P discovery
    python client.py bid item-101 150 alice      # bid transaction
    python client.py close item-101              # checkout transaction
    python client.py deposit carol 200
    python client.py items                       # current prices (from the replicas)
    python client.py wallets
    python client.py replicas                    # role, seq, digest, Lamport clock of each replica
    python client.py peers                       # neighbors and items of each peer
    python client.py events COMMIT ELECTION      # replica events ordered by Lamport time
    python client.py fault 3 after_replicate     # make replica3 crash during the next transaction

Each peer terminal also has a small shell: `peers`, `items`, `lookup <query>`, `add <id> <name> <price>`, `leave`, `crash`.

Starting wallets: alice 500, bob 500, carol 300, dave 1000. Seller peers start at 0.
Items: `item-101` Vintage Guitar and `item-102` Acoustic Amplifier (peer1), `item-201` Antique Clock (peer2), `item-301` Rare Painting (peer3), `item-401` Signed Baseball and `item-402` Vintage Camera (peer4).

## Run the demo
### Automated (about 20 seconds)
    python client.py demo           # add --show to see every service's log as well

It runs every test below and ends with `ALL CHECKS PASSED` (exit code 0).

### Manual (for the video)
Start the services in separate terminals as above, so every service's log is visible.
1. **Complete system running.** After `python client.py replicas`, replica3 is `primary`, and all three replicas show the same `last_seq` and `digest`. `python client.py peers` shows the mesh.
2. **Main workflow and P2P lookup.** Run `lookup vintage`: peer1 and peer4 are found. Then `bid item-101 150 alice`. The result lists the transaction steps. The gateway log shows discovery, then the transaction. The peer logs show flooding, forwarding and dropped duplicates.
3. **Communication among services.** The replica logs show `SEND REPLICATE` / `RECV REPL_ACK` with Lamport timestamps (`[ts=..]`, `clock max(a,b)+1`). The broker logs `MARSHAL` and the delivery. The subscriber prints `NOTIFICATION: alice is the new high bidder`.
4. **Replication.** Every backup logs `BACKUP APPLIED seq 1`. The primary logs `COMMIT seq 1 (3/3 replicas)`. `replicas` shows equal digests.
5. **Transaction rules.** `bid item-101 200 bob` is accepted, and `wallets` shows alice's hold released. `bid item-301 600 carol` is rejected for insufficient funds.
6. **Coordination (conflicting bids).** In several terminals at once, run `bid item-102 70 alice`, `bid item-102 90 bob`, `bid item-102 80 carol`. The primary runs them one at a time with consecutive sequence numbers. `items` shows the highest bid; no update is lost.
7. **Failure and failover.** Press Ctrl+C in the replica3 terminal. `items` still works, served by a backup. The others log `PRIMARY FAILURE detected`, then replica2 logs `ELECTION WON`, `SYNC DONE` and `PRIMARY READY`. `bid item-101 250 alice` succeeds; the gateway log shows `FAILOVER`.
8. **Recovery.** Restart `python replica.py 3`. It logs `RECOVERY FROM DISK`, wins the election, logs `CATCH-UP` from the most up-to-date replica, and becomes primary.
9. **Crash in the middle of a transaction.** Run `fault 3 after_replicate`, then `bid item-401 300 dave`. replica3 dies after replicating. The gateway retries with the same transaction id. The new primary logs `already committed ... (retry, not applied twice)`.
10. **Checkout.** `close item-101` sells the guitar to the highest bidder, moves the money to `peer1`, and the subscriber prints `SOLD`.

## Reproduce the test cases
Rows 1–18 are run automatically by `python client.py demo`. The manual commands assume the system was started as above.

| # | Test | Manual command | Expected result |
|---|---|---|---|
| 1 | System start, election | `client.py replicas` | replica3 primary; all replicas same seq/digest |
| 2 | P2P overlay | `client.py peers` | Every peer lists the other three as neighbors |
| 3 | P2P lookup | `client.py lookup vintage` | Sellers peer1 and peer4 |
| 4 | Bid transaction + replication | `client.py bid item-101 150 alice` | `accepted`, `replicas: 3`; all digests equal |
| 5 | Rejected bid (too low) | `bid item-101 140 bob` | `rejected`, nothing changes |
| 6 | Outbid (multi-step) | `bid item-101 200 bob`, then `wallets` | bob held 200, alice held 0 |
| 7 | Insufficient funds | `bid item-301 600 carol` | `rejected: insufficient funds` |
| 8 | Unknown item | `bid spaceship 50 alice` | `not_found` |
| 9 | Pub-sub | subscriber terminal | `NOTIFICATION` for each accepted bid |
| 10 | Conflicting bids at the same time | `bid item-102 70 alice`, `90 bob`, `80 carol`, `75 dave` at once | Accepted bids get consecutive seq numbers, each higher than the last; final price 90; replicas identical |
| 11 | Primary crash, read from backup | kill replica3; `items` | Served by a backup, data unchanged |
| 12 | Failover | `bid item-101 250 alice` | `accepted` by replica2 after retries |
| 13 | Replica recovery | `python replica.py 3` | replica3 catches up, becomes primary, all digests equal |
| 14 | Crash mid-transaction, exactly once | `fault 3 after_replicate`; `bid item-401 300 dave` | `accepted`, `duplicate: true`; item-401 has exactly one bid |
| 15 | Quorum | kill replica2 as well; `bid item-201 100 carol` | `unavailable` (1 of 3, 2 needed); `items` still works |
| 16 | Rejoin | restart replica2 and replica3; bid again | All 3 identical; bid `accepted` |
| 17 | Checkout transaction | `close item-101` | `sold` to alice for 250; peer1 balance 250; closing again is `rejected` |
| 18 | Seller peer crash | kill peer4; `bid item-402 120 bob` | `not_found`; other items still work; `events` shows 0 ordering violations |
| 19 | Multi-hop lookup (chain) | `peer.py peer1 7001`; `peer2 7002 --join 7001 --max-neighbors 1`; `peer3 7003 --join 7002 --max-neighbors 1`; `peer4 7004 --join 7003 --max-neighbors 1`; then `lookup item-401` in peer1's shell | Route `peer1 -> peer2 -> peer3 -> peer4` |
| 20 | TTL limit (chain) | start peer1 with `--ttl 2`, then `lookup item-401` | No result: `TTL expired` at peer3 |
| 21 | Overlay repair (chain) | `leave` in peer2's shell, then `lookup item-401` in peer1 | peer1 reconnects to peer3; route `peer1 -> peer3 -> peer4` |

## Troubleshooting
* **"Python was not found" on Windows:** use `py` instead of `python` (see Required software).
* **"port ... is already in use":** a service from an earlier run, or another program, still holds the port. Run `python client.py stop`. If the port is held by another program, on Windows `netstat -ano | findstr :9003` shows its PID and `taskkill /F /PID <pid>` ends it.
* **Windows Firewall asks about Python:** you can allow it or cancel. Everything runs on `localhost`, so the system works either way.
* **Demo checks fail after you started services by hand:** stop them with Ctrl+C in each terminal (or `python client.py stop`) before running `python client.py demo`.

## How it works

### Replication strategy: primary-backup with a majority quorum
* There are 3 replicas. Each holds a full copy of the ledger: items, bids, wallets, the transaction log and the results of committed transactions.
* The **primary** is the leader chosen by the **Bully election** (highest live id). Only the primary runs transactions. Backups refuse them and tell the gateway who the primary is.
* For each transaction, the primary:
  1. checks it on a copy of its data,
  2. gives it the next **sequence number** and its **Lamport timestamp**,
  3. sends `REPLICATE {seq, txn_id, op, args}` to every backup.
* A backup applies entries **only in sequence order** and only from its current primary. It saves the data to disk, then answers `REPL_ACK`. A backup that is behind answers `REPL_NACK`, and the primary sends it a full **snapshot** (state transfer).
* The transaction **commits** when a **majority (2 of 3)** of replicas have it. The primary then applies it, saves it and answers. With fewer replicas reachable, the write is refused (`unavailable`), but reads still work.
* Backups re-run the same deterministic transaction in the same order, so all replicas reach the same state (state machine replication). A **digest** (hash of the data) makes this easy to check.

### Consistency model
* **Strong consistency (linearizable writes).** All writes go through one primary, in one total order (sequence numbers). A write is acknowledged only after a majority has it. Any two majorities overlap, so a committed write survives the failure of any single replica, and the next primary always has it.
* **Reads** come from the primary, so they are up to date. If the primary is down, the gateway reads from a backup and the reply says which replica answered. A live backup normally has every committed write. One that missed updates is brought up to date on the next transaction (snapshot) or at the next election.
* **Rules that always hold** (`check_invariants`): total money equals starting money plus deposits; each user's held money equals the sum of the bids they lead; no balance is negative. These rules are checked on every replica.

### Coordination
* **Lamport clocks.** Every replica keeps a counter `C`:
  * local event or send: `C = C + 1`, and the message carries `ts = C`;
  * receive: `C = max(C, ts) + 1`.

  A restarted replica continues from its last logged value. `python client.py events` merges all replicas' events in `(L, replica id)` order and checks that every message was received after it was sent.
* **Bully election.** A replica starts an election when it starts, when the primary stops answering heartbeats, or when it gets `ELECTION` from a lower replica. It sends `ELECTION` to all higher ids. If none answers `OK`, it wins and sends `COORDINATOR` to the lower ones. A restarted higher id takes over again, but only after catching up.
* **Mutual exclusion on the shared ledger.** Only the primary may change the ledger. It runs transactions one at a time (a lock around each transaction), and each gets the next sequence number. Two conflicting bids therefore never read the same old price, so there are no lost updates (test 10). Backups accept updates only from their current primary, so an old primary cannot write.

### Transaction design
Each transaction first **checks every step without changing anything**, then **applies all steps together**. If any check fails, the transaction is rejected and nothing changes. The primary runs these checks on a copy of its data before replicating.

**Bid placement** (`bid`):
1. Find the item. An item a seller listed later on the P2P network (`add` in a peer shell) is opened from its listing.
2. The amount must be higher than the current price. The bidder must not be the seller.
3. The bidder must have enough available money (`balance - held`). A bidder raising their own bid needs only the difference.
4. Hold the amount on the bidder's wallet.
5. Release the hold of the previous highest bidder.
6. Record the new high bid with its sequence number and Lamport timestamp.

**Checkout** (`close`): close the auction, take the price from the winner's held money, pay it to the seller, and mark the item sold. Closing a sold item again is rejected, so there is no double payment.

**Deposit** (`deposit`): add money to a wallet.

**Exactly once:** every transaction has an id (made by the gateway), and committed ids are stored with their results as part of the replicated data. If the gateway retries after a failure, the primary returns the stored result instead of applying it again.

### Fault-tolerance design
| Failure | Detection | Recovery |
|---|---|---|
| Primary replica crashes | Backups ping the primary every 1 s (heartbeat). The gateway gets a connection error | Bully election. The new primary asks every live replica for its last sequence number, adopts the most up-to-date state, sends snapshots to the others, then accepts transactions (`PRIMARY READY`). The gateway finds the new primary and retries |
| Primary crashes during a transaction | Same | If a majority already has the entry, the new primary has it, and the retry returns the stored result. If not, the retry runs it as a new transaction. Either way it is applied once |
| Backup crashes | `REPLICATE` fails | The primary continues while a majority is reachable |
| Two replicas down | Fewer than 2 acknowledgements | Writes refused (`unavailable`), reads still served |
| Replica restarts | – | Loads `data/replicaN.json`. Its election makes the primary re-sync everyone (catch-up or snapshot) |
| Seller peer crashes | Peer heartbeats | Neighbors drop it. Its items cannot be discovered until it returns; everything else works |
| Peer leaves gracefully | `LEAVE` message | It hands its neighbor list over; peers left without links reconnect (overlay repair) |
| Broker down | `publish` fails | Warning logged. The transaction is not affected |

### Messages
One JSON object per line over TCP, one short connection per message. Replica-to-replica messages also carry `sender`, `ts` (Lamport time) and `mid` (message id).

    REPLICATE        {"type": "REPLICATE", "entry": {"seq": 4, "txn_id": "a1b2c3d4", "op": "bid", "args": {...}, "lamport": 212}}
    REPL_ACK / NACK  {"type": "REPL_ACK", "last_seq": 4}   {"type": "REPL_NACK", "reason": "out of sequence", "last_seq": 2}
    REPL_SUMMARY     -> {"type": "SUMMARY", "last_seq": 4, "digest": "5f59439f84ec"}
    SNAPSHOT_REQUEST -> {"type": "SNAPSHOT", "snapshot": {...full ledger...}}
    SNAPSHOT_PUSH    {"type": "SNAPSHOT_PUSH", "snapshot": {...}}
    ELECTION / OK / COORDINATOR / PING / PONG       (Bully election and heartbeat)
    CLIENT_TXN       {"type": "CLIENT_TXN", "txn_id": "a1b2c3d4", "op": "bid", "args": {...}}   (gateway -> primary)
    LOOKUP / RESPONSE / JOIN / JOIN_ACK / LEAVE     (P2P, between peers)
    publish / subscribe / event                     (pub-sub, broker)

### Logs
* Every service writes timestamped logs to `logs/` (`logs/<service>.log`, and `logs/<service>.out` when started by `client.py`).
* Replica events are also saved with their Lamport time in `logs/replica/replicaN.jsonl`. `python client.py events` prints them as one ordered history.

## Description of all milestones
| Milestone | What it added | Where it is now |
|---|---|---|
| 1 – Architecture and system model | Roles, services and shared resources of the auction and marketplace | The architecture above |
| 2 – Communication | TCP request-reply with JSON marshalling, publish-subscribe, group communication | `messaging.py`. Group communication to the replicas grew into replication in `replica.py` |
| 3 – P2P | Mesh overlay, join/leave, flooding lookup with TTL, heartbeat failure detection, resource discovery | `peer.py`; used by the gateway to discover items |
| 4 – Coordination | Lamport clocks, Bully election, mutual exclusion, event ordering | `replica.py`. The election chooses the primary, and the primary orders and serializes all changes to the shared ledger |
| 5 – Replication, transactions, fault tolerance | Replicated ledger, transactions, failover, recovery, the gateway joining all parts | `replica.py`, `gateway.py`, `client.py` |

## Final system limitations
* **Gateway is a single point of entry.** If it is down, users cannot reach the system, although every service behind it keeps running. Several gateways could be run, because all the state they need lives in the replicas.
* **Writes need a majority.** With 2 of 3 replicas down, bids are refused until one returns. This trades availability for consistency.
* **Failover pause.** Writes pause for about 1–3 s while a new primary is elected and synchronized. The gateway retries during this time.
* **The primary does all the work.** Every transaction goes through one replica, which limits throughput as the number of users grows.
* **Full-snapshot state transfer.** A lagging replica is sent the whole ledger, not just the missing entries. This is fine for this data size, but would not scale to a large ledger.
* **Rare edge case on commit.** A write that was refused (no majority) but had already reached one backup can still be adopted by a later primary. The transaction id keeps it from being applied twice; the client sees the stored result if it retries.
* **Timeout-based failure detection.** A very slow node can be treated as failed. Stale primaries are fenced: backups accept updates only from their current primary.
* **Listings are not replicated.** Items are discovered through their seller peer, so an item cannot be bid on while its seller is offline. The auction ledger itself is replicated.
* **Single machine.** All services run on `localhost`.
