"""A single Raft node: leader election and log replication.

This is a teaching simulator, not a production Raft implementation.
Time advances in discrete ticks driven by :class:`~raftlite.cluster.Cluster`,
and messages are plain dataclasses routed by the cluster, so every run is
fully deterministic for a given seed.

Persistent state (survives crash/restart, per the Raft paper):
    current_term, voted_for, log
Volatile state (reset on restart):
    role, commit_index, last_applied, leader bookkeeping, timers
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from enum import Enum


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True)
class LogEntry:
    """One log entry. ``index`` is 1-based, as in the Raft paper."""

    index: int
    term: int
    command: str


@dataclass
class Message:
    """A Raft RPC (or its reply) in flight between two nodes."""

    kind: str  # request_vote | request_vote_reply | append_entries | append_entries_reply
    src: int
    dst: int
    term: int
    # RequestVote
    last_log_index: int = 0
    last_log_term: int = 0
    vote_granted: bool = False
    # AppendEntries
    prev_log_index: int = 0
    prev_log_term: int = 0
    entries: tuple[LogEntry, ...] = ()
    leader_commit: int = 0
    # AppendEntries reply
    success: bool = False
    match_index: int = 0


@dataclass
class Node:
    node_id: int
    peer_ids: list[int]
    seed: int = 0
    # Election timeouts are randomised (in ticks) so that, with high
    # probability, only one candidate times out first and split votes
    # resolve themselves. Heartbeats must be well below the timeout.
    election_timeout_range: tuple[int, int] = (10, 20)
    heartbeat_interval: int = 3

    # --- persistent state ---
    current_term: int = 0
    voted_for: int | None = None
    log: list[LogEntry] = field(default_factory=list)

    # --- volatile state ---
    role: Role = Role.FOLLOWER
    commit_index: int = 0
    last_applied: int = 0
    alive: bool = True
    leader_id: int | None = None

    # --- leader volatile state ---
    next_index: dict[int, int] = field(default_factory=dict)
    match_index: dict[int, int] = field(default_factory=dict)
    votes_received: set[int] = field(default_factory=set)

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed * 1000 + self.node_id)
        self._election_timer = 0
        self._election_timeout = self._draw_timeout()
        self._heartbeat_timer = 0
        # Set by the cluster so it can record "leader of term T" for the
        # one-leader-per-term invariant.
        self.on_become_leader = None  # type: ignore[assignment]

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    @property
    def cluster_size(self) -> int:
        return len(self.peer_ids) + 1

    @property
    def majority(self) -> int:
        return self.cluster_size // 2 + 1

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _draw_timeout(self) -> int:
        lo, hi = self.election_timeout_range
        return self._rng.randint(lo, hi)

    def _reset_election_timer(self) -> None:
        self._election_timer = 0
        self._election_timeout = self._draw_timeout()

    def _become_follower(self, term: int) -> None:
        self.role = Role.FOLLOWER
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.votes_received = set()

    # ------------------------------------------------------------------
    # crash / restart
    # ------------------------------------------------------------------
    def crash(self) -> None:
        self.alive = False

    def restart(self) -> None:
        """Restart keeping persistent state; volatile state is reset."""
        self.alive = True
        self.role = Role.FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id = None
        self.next_index = {}
        self.match_index = {}
        self.votes_received = set()
        self._reset_election_timer()

    # ------------------------------------------------------------------
    # ticking
    # ------------------------------------------------------------------
    def tick(self) -> list[Message]:
        if not self.alive:
            return []
        if self.role is Role.LEADER:
            self._heartbeat_timer += 1
            if self._heartbeat_timer >= self.heartbeat_interval:
                self._heartbeat_timer = 0
                return self._broadcast_append_entries()
            return []
        self._election_timer += 1
        if self._election_timer >= self._election_timeout:
            return self._start_election()
        return []

    # ------------------------------------------------------------------
    # leader election
    # ------------------------------------------------------------------
    def _start_election(self) -> list[Message]:
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}
        self.leader_id = None
        self._reset_election_timer()
        if len(self.votes_received) >= self.majority:  # single-node cluster
            return self._become_leader()
        return [
            Message(
                kind="request_vote",
                src=self.node_id,
                dst=peer,
                term=self.current_term,
                last_log_index=self.last_log_index,
                last_log_term=self.last_log_term,
            )
            for peer in self.peer_ids
        ]

    def _log_is_up_to_date(self, cand_last_term: int, cand_last_index: int) -> bool:
        """Raft §5.4.1: compare last log term first, then length."""
        if cand_last_term != self.last_log_term:
            return cand_last_term > self.last_log_term
        return cand_last_index >= self.last_log_index

    def _handle_request_vote(self, msg: Message) -> list[Message]:
        granted = False
        if msg.term >= self.current_term:
            if msg.term > self.current_term:
                self._become_follower(msg.term)
            already_voted = self.voted_for not in (None, msg.src)
            if not already_voted and self._log_is_up_to_date(
                msg.last_log_term, msg.last_log_index
            ):
                granted = True
                self.voted_for = msg.src
                self._reset_election_timer()
        return [
            Message(
                kind="request_vote_reply",
                src=self.node_id,
                dst=msg.src,
                term=self.current_term,
                vote_granted=granted,
            )
        ]

    def _handle_request_vote_reply(self, msg: Message) -> list[Message]:
        if msg.term > self.current_term:
            self._become_follower(msg.term)
            return []
        if self.role is not Role.CANDIDATE or msg.term != self.current_term:
            return []
        if msg.vote_granted:
            self.votes_received.add(msg.src)
            if len(self.votes_received) >= self.majority:
                return self._become_leader()
        return []

    def _become_leader(self) -> list[Message]:
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self._heartbeat_timer = 0
        self.next_index = {p: self.last_log_index + 1 for p in self.peer_ids}
        self.match_index = {p: 0 for p in self.peer_ids}
        if self.on_become_leader is not None:
            self.on_become_leader(self.node_id, self.current_term)
        # Assert authority immediately so followers don't time out.
        return self._broadcast_append_entries()

    # ------------------------------------------------------------------
    # log replication
    # ------------------------------------------------------------------
    def propose(self, command: str) -> list[Message]:
        """Append a client command (leader only) and start replicating it."""
        if self.role is not Role.LEADER or not self.alive:
            return []
        entry = LogEntry(
            index=self.last_log_index + 1, term=self.current_term, command=command
        )
        self.log.append(entry)
        self._maybe_advance_commit()  # covers single-node clusters
        return self._broadcast_append_entries()

    def _append_entries_for(self, peer: int) -> Message:
        next_idx = max(1, self.next_index.get(peer, self.last_log_index + 1))
        prev_index = next_idx - 1
        prev_term = self.log[prev_index - 1].term if prev_index >= 1 else 0
        entries = tuple(self.log[next_idx - 1 :])
        return Message(
            kind="append_entries",
            src=self.node_id,
            dst=peer,
            term=self.current_term,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.commit_index,
        )

    def _broadcast_append_entries(self) -> list[Message]:
        return [self._append_entries_for(peer) for peer in self.peer_ids]

    def _handle_append_entries(self, msg: Message) -> list[Message]:
        def reply(success: bool, match: int = 0) -> list[Message]:
            return [
                Message(
                    kind="append_entries_reply",
                    src=self.node_id,
                    dst=msg.src,
                    term=self.current_term,
                    success=success,
                    match_index=match,
                )
            ]

        if msg.term < self.current_term:
            return reply(False)

        # A legitimate leader for this (or a newer) term exists: step down.
        self._become_follower(msg.term)
        self.leader_id = msg.src
        self._reset_election_timer()

        # Consistency check (Raft §5.3): our log must contain an entry at
        # prev_log_index with term == prev_log_term.
        if msg.prev_log_index > self.last_log_index:
            return reply(False)
        if msg.prev_log_index >= 1:
            if self.log[msg.prev_log_index - 1].term != msg.prev_log_term:
                return reply(False)

        # Merge entries: truncate at the first conflicting entry, then
        # append everything we don't already have. Entries at or below
        # commit_index are never touched by a correct leader; the assert
        # turns a safety violation into a loud failure instead of silence.
        for entry in msg.entries:
            pos = entry.index - 1
            if pos < len(self.log):
                if self.log[pos].term != entry.term:
                    assert entry.index > self.commit_index, (
                        f"node {self.node_id}: leader tried to overwrite "
                        f"committed entry {entry.index}"
                    )
                    del self.log[pos:]
                    self.log.append(entry)
                # else: already have this exact entry
            else:
                self.log.append(entry)

        if msg.leader_commit > self.commit_index:
            last_new = (
                msg.entries[-1].index if msg.entries else msg.prev_log_index
            )
            self.commit_index = min(msg.leader_commit, last_new, self.last_log_index)
            self.last_applied = self.commit_index

        return reply(True, match=msg.prev_log_index + len(msg.entries))

    def _handle_append_entries_reply(self, msg: Message) -> list[Message]:
        if msg.term > self.current_term:
            self._become_follower(msg.term)
            return []
        if self.role is not Role.LEADER or msg.term != self.current_term:
            return []
        if msg.success:
            if msg.match_index > self.match_index.get(msg.src, 0):
                self.match_index[msg.src] = msg.match_index
                self.next_index[msg.src] = msg.match_index + 1
            if self._maybe_advance_commit():
                # Propagate the new commit index promptly.
                return self._broadcast_append_entries()
            return []
        # Consistency check failed: back next_index up and retry. This
        # walks back until the follower's log matches ours.
        self.next_index[msg.src] = max(1, self.next_index.get(msg.src, 1) - 1)
        return [self._append_entries_for(msg.src)]

    def _maybe_advance_commit(self) -> bool:
        """Advance commit_index to the highest index stored on a majority.

        Raft §5.4.2: a leader only directly commits entries from its own
        term; older entries commit indirectly behind one of those.
        """
        advanced = False
        for index in range(self.last_log_index, self.commit_index, -1):
            if self.log[index - 1].term != self.current_term:
                continue
            stored = 1 + sum(
                1 for peer in self.peer_ids if self.match_index.get(peer, 0) >= index
            )
            if stored >= self.majority:
                self.commit_index = index
                self.last_applied = index
                advanced = True
                break
        return advanced

    # ------------------------------------------------------------------
    # dispatch
    # ------------------------------------------------------------------
    def handle(self, msg: Message) -> list[Message]:
        if not self.alive:
            return []
        handler = {
            "request_vote": self._handle_request_vote,
            "request_vote_reply": self._handle_request_vote_reply,
            "append_entries": self._handle_append_entries,
            "append_entries_reply": self._handle_append_entries_reply,
        }[msg.kind]
        return handler(msg)
