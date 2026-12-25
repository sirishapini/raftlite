# raftlite

A deterministic **Raft consensus simulator** in pure Python (standard library
only — no dependencies). It models leader election, log replication, network
partitions, and node crash/restart on a discrete tick clock, checks Raft's
safety invariants as it runs, and renders the cluster as an ASCII dashboard
in your terminal.

Because time and randomness are seeded, every run is reproducible: the same
seed always produces the same elections, the same logs, and the same output.
That makes it handy for learning Raft, demonstrating failure scenarios, and
writing tests that never flake.

> This is a teaching simulator, not a production Raft implementation: there
> are no sockets, no disk persistence, and no log compaction/snapshotting.

## Quick start

Requires Python 3.10+. No installation needed to try it:

```bash
git clone <this-repo>
cd raftlite
python -m raftlite demo        # election, replication, leader crash, recovery
python -m raftlite partition   # minority stalls, majority commits, heal
python -m unittest discover -s tests -v
```

Options: `--nodes N` (cluster size, default 5) and `--seed S` (default 42),
e.g. `python -m raftlite demo --nodes 3 --seed 7`.

## What it models

- **Leader election** — terms, randomised election timeouts (10–20 ticks,
  heartbeats every 3), one vote per term, and the vote-granting rule that a
  candidate's log must be at least as up-to-date as the voter's
  (last log term first, then length — Raft §5.4.1).
- **Log replication** — `AppendEntries` with the `prev_log_index` /
  `prev_log_term` consistency check (§5.3); on failure the leader backs
  `next_index` up and retries until the follower's log matches, truncating
  conflicting uncommitted entries.
- **Commit advancement** — an entry commits once stored on a majority, and a
  leader only directly commits entries from its own term (§5.4.2); older
  entries commit indirectly behind them.
- **Network partitions** — split the cluster into groups; messages only flow
  inside a group. A minority leader keeps accepting writes it can never
  commit, the majority elects a new leader in a higher term, and healing the
  partition overwrites the minority's uncommitted entries.
- **Crash / restart** — persistent state (`current_term`, `voted_for`, log)
  survives; volatile state (role, commit index, timers) resets, exactly as
  in the paper. A restarted node catches up from the leader.
- **Safety invariants**, recorded throughout every run and checked on demand:
  1. at most one leader per term,
  2. log matching (same index + term ⇒ identical prefix),
  3. committed entries are never lost or changed (still held by a majority).

## Architecture

```mermaid
flowchart LR
    CLI["cli.py<br/>demo / partition scenarios"] --> Cluster
    Dash["dashboard.py<br/>ASCII cluster view"] --> Cluster
    subgraph Cluster["cluster.py — tick clock, message routing,<br/>partitions, crashes, invariant checks"]
        N0["Node 0"] <-->|"RequestVote /<br/>AppendEntries"| N1["Node 1"]
        N1 <--> N2["Node 2"]
        N2 <--> N0
    end
    N0 -.-> Node["node.py — one Raft node:<br/>election, replication, commit"]
```

```
raftlite/
├── raftlite/
│   ├── node.py       # one Raft node: roles, terms, voting, replication
│   ├── cluster.py    # tick clock, routing, partitions, crashes, invariants
│   ├── dashboard.py  # ASCII terminal visualisation
│   └── cli.py        # `demo` and `partition` scenarios
└── tests/
    └── test_raftlite.py   # 17 deterministic, seeded unittest cases
```

Each node is a small state machine. `tick()` advances its timers and returns
outgoing messages; `handle(msg)` processes one RPC and returns replies. The
cluster routes messages (dropping any that cross a partition or involve a
crashed node) until the system is quiescent, then records any newly committed
entries for the invariant checks.

## Demo output

Actual output of `python -m raftlite partition` (seed 42), trimmed to the
interesting stages — note the two leaders in different terms during the
partition, and the uncommitted `b=minority` entry being overwritten on heal
while committed `a=1` is preserved:

```
--> network partition: minority [4, 0] | majority [1, 2, 3]

2. minority write stuck uncommitted; majority write committed  (raftlite cluster  t=83  seed=42)
network: PARTITIONED  {0,4}  |  {1,2,3}
node  role       term  commit  log (* = committed)
------------------------------------------------------------------------
0     follower   1     1       [1:a=1*] [1:b=minority ]
1     follower   2     2       [1:a=1*] [2:b=majority*]
2     follower   2     2       [1:a=1*] [2:b=majority*]
3     LEADER     2     2       [1:a=1*] [2:b=majority*]
4     LEADER     1     1       [1:a=1*] [1:b=minority ]
invariants: OK (one leader/term, log matching, committed entries preserved)

--> partition healed

3. healed: uncommitted minority entry overwritten, a=1 preserved  (raftlite cluster  t=123  seed=42)
network: connected
node  role       term  commit  log (* = committed)
------------------------------------------------------------------------
0     follower   2     2       [1:a=1*] [2:b=majority*]
1     follower   2     2       [1:a=1*] [2:b=majority*]
2     follower   2     2       [1:a=1*] [2:b=majority*]
3     LEADER     2     2       [1:a=1*] [2:b=majority*]
4     follower   2     2       [1:a=1*] [2:b=majority*]
invariants: OK (one leader/term, log matching, committed entries preserved)

partition result: OK
```

## Using it as a library

```python
from raftlite import Cluster, render

cluster = Cluster(size=5, seed=42)
leader = cluster.run_until_leader()
cluster.propose("x=1")
cluster.tick(5)
print(render(cluster))

cluster.partition([[0, 1], [2, 3, 4]])   # split the network
cluster.tick(60)                          # majority side elects a leader
cluster.heal()
cluster.tick(40)
assert cluster.check_invariants() == []
```

## Tests

```bash
python -m unittest discover -s tests -v
```

17 seeded tests cover election safety across seeds, vote-granting rules,
stale-term rejection, the `AppendEntries` consistency check, conflict
truncation, minority/majority partition behaviour, healing, leader crash and
restart catch-up, persistent-vs-volatile state, a combined chaos scenario,
and the dashboard. They run in well under a second.

## Reference

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm*
  (USENIX ATC 2014) — section numbers cited in the code refer to this paper.

## License

MIT — see [LICENSE](LICENSE).
