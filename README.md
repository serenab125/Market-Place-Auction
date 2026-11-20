# Online Auction – Milestone 4: Coordination

Python processes that talk over TCP sockets using newline-delimited JSON messages. Only the Python standard library is used.

This milestone adds Lamport logical clocks, Bully leader election, centralized mutual exclusion, event ordering and a shared auction item that needs coordination.

## Required software
Python 3.8 or newer. Works on Windows, macOS and Linux. All nodes run on `localhost`.

## Installing dependencies
None. `pip install` is not needed.

## What was added

| Requirement | Where it is implemented |
|---|---|
| Logical clock on each node | `coord_node.py`, class `LamportClock` (one per `Node`) |
| Messages carry logical timestamps | `Node.send()` stamps every message (and every reply) with `ts`; `Node.receive()` applies the receive rule |
| Leader election | Bully algorithm: `start_election()`, `run_election()`, `become_leader()`, `on_coordinator()` |
| Leader failure / replacement | Heartbeat to the leader every 1 s (`heartbeat_loop`). On failure a new election runs, and the new leader rebuilds the lock state (`recover()`) |
| Mutual exclusion | Centralized algorithm. The elected leader is the lock coordinator (`on_request`, `grant_next`, `on_release`, `acquire`, `release`) |
| Event ordering | The lock queue is served in Lamport order `(req_ts, node id)`. `order_events.py` merges all node logs into one Lamport-ordered history and checks `L(send) < L(receive)` for every message |
| Shared resource | `shared_resource.py`: the auction item in `shared/auction_item.json`. Every bid is a read-modify-write inside the critical section |
| Evidence that conflicts are prevented | `shared/access.log` (ENTER/EXIT/CONFLICT lines), the final price check, and the `--no-mutex` comparison mode |

### Files
| File | Role |
|---|---|
| `coord_node.py` | The coordination node: Lamport clock, Bully election, heartbeat, mutex coordinator and requester, bidding, interactive shell |
| `coord_client.py` | Command line client: `status`, `bid`, `election`, `crash`, `resource` |
| `shared_resource.py` | The shared auction item and its access log. `python shared_resource.py reset` / `show` |
| `order_events.py` | Merges `logs/coord/*.jsonl` into one history ordered by Lamport time and checks message ordering |
| `run_coord_demo.py` | Starts real node processes, performs every required action and prints PASS/FAIL |
| `messages.py` | Shared helpers from Milestone 2; `coord_node.py` imports `setup_logging` and `HOST` from it |

Nodes: `node1`–`node4` on ports `8001`–`8004`. A higher id means a higher priority in the Bully election.

## Quick start: automated demo
    python run_coord_demo.py                       # everything (about 40 seconds)
    python run_coord_demo.py --scenario normal     # election, clocks, mutex, ordering
    python run_coord_demo.py --scenario failover   # leader crash, crash during a lock queue, rejoin
    python run_coord_demo.py --scenario unsafe     # the same bids without the mutex: conflicts appear

The demo ends with `ALL CHECKS PASSED` (exit code 0).

## Start each node manually (one terminal each)
    python shared_resource.py reset     # price back to 100, empty access log
    python coord_node.py 1
    python coord_node.py 2
    python coord_node.py 3
    python coord_node.py 4

Options: `--nodes N` (default 4), `--hold SECONDS` (time inside the critical section, default 0.3), `--no-mutex` (unsafe mode).

Each node terminal has a small shell: `status`, `bid [count]`, `election`, `crash`, `quit`. From another terminal:

    python coord_client.py --node 1 status
    python coord_client.py --node 2 bid --count 3
    python coord_client.py --node 4 crash
    python coord_client.py resource
    python order_events.py --grep WANT "GRANT decision" ENTER "EXIT critical"

## Run the demo (video)
1. **Logical timestamps in messages.** Start the four nodes. Every line has `L=<clock>`. `SEND` lines show `[ts=..]`. `RECV` lines show the update, for example `clock max(9,14)+1=15`.
2. **Leader election.** Each node runs an election when it starts. Watch `ELECTION started`, `OK`, `ELECTION WON: node4` and `LEADER is now node4`. Run `status` on any node.
3. **Mutual exclusion.** In two or more terminals at the same time, run `python coord_client.py --node N bid --count 3`. node4 logs `QUEUE: ... queue=[node2@61, node3@65]` and `GRANT decision: node2 has the smallest (req_ts, id)`.
4. **Conflicts are prevented.** Run `python coord_client.py resource`. The price equals `100 + 10 × number of bids` and there are `0 violation(s)`. In `shared/access.log`, ENTER and EXIT always alternate.
5. **Leader failure and replacement.** Type `crash` in node4. Within about 1 s the others log `LEADER FAILURE detected`, then node3 logs `ELECTION WON` and `RECOVERY: lock state rebuilt`. Bids keep working.
6. **Rejoin.** Restart `python coord_node.py 4`. It bullies node3 (`STEP DOWN`) and is leader again.
7. **Comparison without coordination.** Run `python run_coord_demo.py --scenario unsafe`. The same 12 bids lose updates (price below 220) and `CONFLICT` lines appear.

## Reproduce the test cases
| # | Test | Command | Expected result |
|---|---|---|---|
| 1 | Election on start | start node1..node4 | All `status` show `"leader": 4` |
| 2 | Lamport clocks | `status` on each node; read any log | Every node has a clock > 0. For every message `RECV` L > `SEND` L |
| 3 | Concurrent bids with mutex | 4 × `bid --count 3` at the same time | Price 220, 12 entries, 0 violations |
| 4 | Ordered queue | node4 log | `GRANT decision` always picks the smallest `(req_ts, id)` in the queue |
| 5 | Event ordering | `python order_events.py --check` | `0 violation(s) of L(send) < L(receive)` |
| 6 | Leader crash | `coord_client.py --node 4 crash` | node3 elected within about 2 s; bids still work |
| 7 | Coordinator crash while nodes wait | bids from node1 and node2, then crash leader node3 | node2 elected, `RECOVERY` finds the current holder and the waiting requests with their original timestamps. All bids finish, price correct, 0 violations |
| 8 | Rejoin of a higher node | restart node4 | node4 leader again (bully) |
| 9 | No mutex (control) | `--scenario unsafe` | Lost updates and `CONFLICT` lines |

## How it works

### Logical clock design (Lamport)
Each node has one integer counter `C`, starting at 0. A restarted node continues from the last value in its own event log, so its clock never goes back.

| Event | Rule |
|---|---|
| Local event (wants the lock, enters/exits the critical section, election won, ...) | `C = C + 1` |
| Send a message (including replies) | `C = C + 1`, and the message carries `ts = C` |
| Receive a message with `ts` | `C = max(C, ts) + 1` |

This guarantees: if a happened-before b, then L(a) < L(b). Sorting all events by `(L, node id)` gives one total order that respects causality. `order_events.py` does this and checks that every message's receive has a larger timestamp than its send. Heartbeat PING/PONG also carry timestamps, but they are not printed, to keep the logs readable.

### Messages
One JSON object per line over TCP, one short connection per message. Every node-to-node message has `type`, `sender`, `ts` (Lamport time) and `mid` (message id, used to pair send and receive).

    ELECTION     {"type": "ELECTION", "sender": 2, "ts": 41, "mid": "node2-41"}            -> reply OK
    COORDINATOR  {"type": "COORDINATOR", "sender": 4, "ts": 50, ...}                         -> reply ACK
    REQUEST      {"type": "REQUEST", "sender": 2, "ts": 62, "req_ts": 61, ...}              (to the leader)
    GRANT        {"type": "GRANT", "sender": 4, "ts": 90, "req_ts": 61, ...}
    RELEASE      {"type": "RELEASE", "sender": 2, "ts": 99, ...}                              -> reply RELEASE_ACK
    STATE_QUERY  {"type": "STATE_QUERY", ...}  -> {"type": "STATE", "state": "held|waiting|idle", "req_ts": 61}
    PING / PONG  heartbeat to the leader

### Leader election (Bully)
1. A node starts an election when it starts, when the leader stops answering heartbeats, or when it receives `ELECTION` from a lower node.
2. It sends `ELECTION` to every node with a higher id.
3. If none answers `OK`, it wins. It sends `COORDINATOR` to all lower nodes (acknowledged), then becomes the lock coordinator.
4. If a higher node answers `OK`, that node takes over. The node waits up to 3 s for `COORDINATOR`, otherwise it starts again.
5. A node that receives `COORDINATOR` from a lower id starts its own election. This is how a restarted node4 takes leadership back.

### Mutual exclusion (centralized, coordinator = leader)
1. **Request.** The node ticks its clock and records this value as its request timestamp `req_ts`. It sends `REQUEST(req_ts)` to the leader.
2. **Queue.** The coordinator keeps a queue of `node -> req_ts`. If the lock is free, it grants it to the entry with the smallest `(req_ts, node id)`.
3. **Grant.** `GRANT` is accepted only if it comes from the node that is currently the leader. A stale grant from an old leader is returned.
4. **Critical section.** The node applies its bid to the shared item.
5. **Release.** The node sends `RELEASE` (acknowledged, so its next `REQUEST` cannot overtake it). The coordinator grants the lock to the next node in Lamport order.

**Coordinator failure.** The new leader does not know who holds the lock. Before granting anything, it sends `STATE_QUERY` to every node and rebuilds the holder and the queue. Waiting nodes resend `REQUEST` to the new leader with their *original* timestamp, so their place in the order is kept. Requests that arrive during recovery wait until it is done. If the node holding the lock crashes, the coordinator notices with a ping and takes the lock back.

### Shared resource
`shared/auction_item.json` (the Vintage Guitar, starting price 100) is read and written by all node processes. A bid reads the price, works for `--hold` seconds, then writes `price + 10`. Without coordination, two concurrent bids read the same price and one update is lost. On entry, the node also checks the `in_use_by` field. If another node is already inside, it writes a `CONFLICT` line to `shared/access.log`. With the mutex, the price is always `100 + 10 × bids`, and ENTER/EXIT lines never overlap.

### Known limitations
* The coordinator is a single point of contention. While it is down (about 1–2 s), no new lock is granted. Safety is kept, but there is a short delay.
* The failure detector is timeout-based. A very slow leader could be treated as failed. If it comes back, the bully rule makes the higher id leader again, and stale grants are rejected.
* The shared file lives on one machine (all nodes run on `localhost`).
