"""A simulated cluster: tick clock, message routing, partitions, crashes.

The cluster also records safety evidence as it runs:

- ``leaders_by_term`` — every node that ever became leader, by term
  (invariant: at most one leader per term).
- ``committed`` — every entry ever observed committed, by index
  (invariant: a committed entry is never lost or changed).
"""

from __future__ import annotations

from .node import Message, Node, Role


class Cluster:
    def __init__(self, size: int = 5, seed: int = 42) -> None:
        if size < 1:
            raise ValueError("cluster size must be at least 1")
        self.seed = seed
        self.time = 0
        self.nodes: dict[int, Node] = {}
        for node_id in range(size):
            peers = [p for p in range(size) if p != node_id]
            node = Node(node_id=node_id, peer_ids=peers, seed=seed)
            node.on_become_leader = self._record_leader
            self.nodes[node_id] = node
        self._queue: list[Message] = []
        self._partition: list[set[int]] | None = None
        self.leaders_by_term: dict[int, set[int]] = {}
        self.committed: dict[int, tuple[int, str]] = {}

    # ------------------------------------------------------------------
    # topology / faults
    # ------------------------------------------------------------------
    def partition(self, groups: list[list[int]]) -> None:
        """Split the network; messages only flow inside each group."""
        flat = [n for group in groups for n in group]
        if sorted(flat) != sorted(self.nodes):
            raise ValueError("partition groups must cover every node exactly once")
        self._partition = [set(g) for g in groups]

    def heal(self) -> None:
        self._partition = None

    @property
    def partition_groups(self) -> list[list[int]] | None:
        if self._partition is None:
            return None
        return [sorted(g) for g in self._partition]

    def _can_talk(self, src: int, dst: int) -> bool:
        if self._partition is None:
            return True
        return any(src in g and dst in g for g in self._partition)

    def crash(self, node_id: int) -> None:
        self.nodes[node_id].crash()

    def restart(self, node_id: int) -> None:
        self.nodes[node_id].restart()

    # ------------------------------------------------------------------
    # driving the simulation
    # ------------------------------------------------------------------
    def leaders(self) -> list[Node]:
        return [n for n in self.nodes.values() if n.alive and n.role is Role.LEADER]

    def leader(self) -> Node | None:
        """The leader with the highest term, if any node believes it leads."""
        current = self.leaders()
        return max(current, key=lambda n: n.current_term) if current else None

    def propose(self, command: str, node_id: int | None = None) -> bool:
        """Propose a command to the current leader (or a named node).

        Returns False if the target is not a (live) leader. Note a leader
        cut off in a minority partition still *accepts* the entry — it
        just can never commit it, exactly as in real Raft.
        """
        target = self.nodes[node_id] if node_id is not None else self.leader()
        if target is None or not target.alive or target.role is not Role.LEADER:
            return False
        self._queue.extend(target.propose(command))
        self._deliver()
        self._observe_commits()
        return True

    def tick(self, steps: int = 1) -> None:
        for _ in range(steps):
            self.time += 1
            for node in self.nodes.values():
                self._queue.extend(node.tick())
            self._deliver()
            self._observe_commits()

    def run_until_leader(self, max_ticks: int = 200) -> Node | None:
        for _ in range(max_ticks):
            leader = self.leader()
            if leader is not None:
                # Give heartbeats a moment so followers recognise it too.
                self.tick(3)
                return self.leader()
            self.tick()
        return self.leader()

    def _deliver(self) -> None:
        """Deliver queued messages until quiescent (replies included)."""
        guard = 0
        while self._queue:
            guard += 1
            if guard > 100_000:  # pragma: no cover - safety net
                raise RuntimeError("message delivery did not quiesce")
            msg = self._queue.pop(0)
            src, dst = self.nodes[msg.src], self.nodes[msg.dst]
            if not src.alive or not dst.alive:
                continue
            if not self._can_talk(msg.src, msg.dst):
                continue  # dropped by the partition
            self._queue.extend(dst.handle(msg))

    # ------------------------------------------------------------------
    # safety evidence / invariants
    # ------------------------------------------------------------------
    def _record_leader(self, node_id: int, term: int) -> None:
        self.leaders_by_term.setdefault(term, set()).add(node_id)

    def _observe_commits(self) -> None:
        for node in self.nodes.values():
            for entry in node.log[: node.commit_index]:
                seen = self.committed.setdefault(
                    entry.index, (entry.term, entry.command)
                )
                assert seen == (entry.term, entry.command), (
                    f"committed entry {entry.index} changed: {seen} -> "
                    f"{(entry.term, entry.command)}"
                )

    def check_invariants(self) -> list[str]:
        """Return a list of invariant violations (empty means safe)."""
        problems: list[str] = []

        # 1. At most one leader per term.
        for term, leaders in sorted(self.leaders_by_term.items()):
            if len(leaders) > 1:
                problems.append(f"term {term} had multiple leaders: {sorted(leaders)}")

        # 2. Log matching: same index + term => identical prefix.
        nodes = list(self.nodes.values())
        for i, a in enumerate(nodes):
            for b in nodes[i + 1 :]:
                for ea, eb in zip(a.log, b.log):
                    if ea.index == eb.index and ea.term == eb.term:
                        prefix_a = [(e.term, e.command) for e in a.log[: ea.index]]
                        prefix_b = [(e.term, e.command) for e in b.log[: eb.index]]
                        if prefix_a != prefix_b:
                            problems.append(
                                f"log matching violated between nodes "
                                f"{a.node_id} and {b.node_id} at index {ea.index}"
                            )

        # 3. Committed entries are never lost: every committed entry must
        #    still exist, unchanged, on a majority of nodes (and therefore
        #    on any future leader, by the vote-granting rule).
        for index, (term, command) in sorted(self.committed.items()):
            holders = sum(
                1
                for n in nodes
                if len(n.log) >= index
                and (n.log[index - 1].term, n.log[index - 1].command) == (term, command)
            )
            if holders < (len(nodes) // 2 + 1):
                problems.append(
                    f"committed entry {index} ({command!r}) held by only "
                    f"{holders}/{len(nodes)} nodes"
                )
        return problems
