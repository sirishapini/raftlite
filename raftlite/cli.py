"""Command-line scenarios: ``python -m raftlite demo|partition``."""

from __future__ import annotations

import argparse
import sys

from .cluster import Cluster
from .dashboard import render


def _show(cluster: Cluster, title: str) -> None:
    print(render(cluster, title))
    print()


def run_demo(nodes: int = 5, seed: int = 42) -> int:
    """Elect a leader, replicate commands, crash the leader, recover."""
    if nodes < 3:
        print("demo scenario needs at least 3 nodes (leader crash recovery)",
              file=sys.stderr)
        return 2
    cluster = Cluster(size=nodes, seed=seed)

    leader = cluster.run_until_leader()
    if leader is None:
        print("no leader elected", file=sys.stderr)
        return 1
    _show(cluster, f"1. leader elected: node {leader.node_id} (term {leader.current_term})")

    for command in ("x=1", "y=2", "x=3"):
        cluster.propose(command)
        cluster.tick(4)
    _show(cluster, "2. three commands replicated and committed")

    old_leader = cluster.leader()
    assert old_leader is not None
    cluster.crash(old_leader.node_id)
    print(f"--> crashed leader node {old_leader.node_id}\n")
    cluster.tick(60)
    new_leader = cluster.leader()
    if new_leader is None:
        print("no new leader after crash", file=sys.stderr)
        return 1
    _show(
        cluster,
        f"3. new leader node {new_leader.node_id} "
        f"(term {new_leader.current_term}) after crash",
    )

    cluster.propose("z=9")
    cluster.tick(4)
    cluster.restart(old_leader.node_id)
    print(f"--> restarted node {old_leader.node_id} (persistent log kept)\n")
    cluster.tick(30)
    _show(cluster, "4. restarted node caught up; z=9 committed everywhere")

    problems = cluster.check_invariants()
    print("demo result:", "OK" if not problems else f"FAILED {problems}")
    return 0 if not problems else 1


def run_partition(nodes: int = 5, seed: int = 42) -> int:
    """Split the cluster; only the majority side can make progress."""
    if nodes < 3:
        print("partition scenario needs at least 3 nodes", file=sys.stderr)
        return 2
    cluster = Cluster(size=nodes, seed=seed)
    leader = cluster.run_until_leader()
    if leader is None:
        print("no leader elected", file=sys.stderr)
        return 1
    cluster.propose("a=1")
    cluster.tick(4)
    _show(cluster, f"1. leader node {leader.node_id}; a=1 committed")

    minority = [leader.node_id] + [
        n for n in cluster.nodes if n != leader.node_id
    ][: nodes // 2 - 1]
    majority = [n for n in cluster.nodes if n not in minority]
    cluster.partition([minority, majority])
    print(f"--> network partition: minority {minority} | majority {majority}\n")

    # The old leader still accepts writes, but without a majority they
    # can never commit.
    cluster.propose("b=minority", node_id=leader.node_id)
    cluster.tick(60)  # majority side elects a new leader in a higher term
    majority_leader = max(
        (cluster.nodes[n] for n in majority),
        key=lambda n: (n.role.value == "leader", n.current_term),
    )
    cluster.propose("b=majority", node_id=majority_leader.node_id)
    cluster.tick(6)
    _show(
        cluster,
        "2. minority write stuck uncommitted; majority write committed",
    )

    cluster.heal()
    print("--> partition healed\n")
    cluster.tick(40)
    _show(
        cluster,
        "3. healed: uncommitted minority entry overwritten, a=1 preserved",
    )

    problems = cluster.check_invariants()
    print("partition result:", "OK" if not problems else f"FAILED {problems}")
    return 0 if not problems else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="raftlite",
        description="Deterministic Raft consensus simulator (stdlib only).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("demo", "election, replication, leader crash and recovery"),
        ("partition", "network partition: minority stalls, majority commits, heal"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--nodes", type=int, default=5, help="cluster size (default 5)")
        p.add_argument("--seed", type=int, default=42, help="random seed (default 42)")
    args = parser.parse_args(argv)
    if args.command == "demo":
        return run_demo(nodes=args.nodes, seed=args.seed)
    return run_partition(nodes=args.nodes, seed=args.seed)


if __name__ == "__main__":
    raise SystemExit(main())
