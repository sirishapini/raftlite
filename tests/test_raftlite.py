"""Deterministic tests: every cluster is seeded, so runs never flake."""

import unittest

from raftlite import Cluster, LogEntry, Message, Node, Role, render


def elected_cluster(size=5, seed=42):
    cluster = Cluster(size=size, seed=seed)
    leader = cluster.run_until_leader()
    assert leader is not None
    return cluster, leader


class TestElection(unittest.TestCase):
    def test_single_leader_elected(self):
        cluster, leader = elected_cluster()
        self.assertEqual(len(cluster.leaders()), 1)
        self.assertEqual(cluster.leader().node_id, leader.node_id)
        for node in cluster.nodes.values():
            if node.node_id != leader.node_id:
                self.assertEqual(node.role, Role.FOLLOWER)
                self.assertEqual(node.current_term, leader.current_term)

    def test_one_leader_per_term_across_seeds(self):
        for seed in range(10):
            cluster, _ = elected_cluster(seed=seed)
            cluster.tick(50)
            for term, leaders in cluster.leaders_by_term.items():
                self.assertEqual(len(leaders), 1, f"seed={seed} term={term}")

    def test_deterministic_for_same_seed(self):
        def run():
            cluster, leader = elected_cluster(seed=7)
            cluster.propose("x=1")
            cluster.tick(10)
            return leader.node_id, leader.current_term, [
                (e.term, e.command) for e in leader.log
            ]

        self.assertEqual(run(), run())

    def test_vote_denied_to_stale_log_candidate(self):
        voter = Node(node_id=0, peer_ids=[1, 2], seed=1)
        voter.current_term = 2
        voter.log = [LogEntry(1, 2, "a=1"), LogEntry(2, 2, "b=2")]
        # Candidate in a newer term but with a shorter, older log.
        reply = voter.handle(
            Message(
                kind="request_vote", src=1, dst=0, term=3,
                last_log_index=1, last_log_term=1,
            )
        )[0]
        self.assertFalse(reply.vote_granted)

    def test_vote_granted_once_per_term(self):
        voter = Node(node_id=0, peer_ids=[1, 2], seed=1)
        first = voter.handle(
            Message(kind="request_vote", src=1, dst=0, term=1)
        )[0]
        second = voter.handle(
            Message(kind="request_vote", src=2, dst=0, term=1)
        )[0]
        self.assertTrue(first.vote_granted)
        self.assertFalse(second.vote_granted)

    def test_stale_term_rpc_rejected(self):
        node = Node(node_id=0, peer_ids=[1, 2], seed=1)
        node.current_term = 5
        vote_reply = node.handle(
            Message(kind="request_vote", src=1, dst=0, term=3)
        )[0]
        ae_reply = node.handle(
            Message(kind="append_entries", src=1, dst=0, term=3)
        )[0]
        self.assertFalse(vote_reply.vote_granted)
        self.assertFalse(ae_reply.success)
        self.assertEqual(node.current_term, 5)


class TestReplication(unittest.TestCase):
    def test_entries_replicate_and_commit(self):
        cluster, leader = elected_cluster()
        for command in ("x=1", "y=2", "x=3"):
            self.assertTrue(cluster.propose(command))
            cluster.tick(4)
        for node in cluster.nodes.values():
            self.assertEqual([e.command for e in node.log], ["x=1", "y=2", "x=3"])
            self.assertEqual(node.commit_index, 3)
        self.assertEqual(cluster.check_invariants(), [])

    def test_follower_cannot_accept_proposals(self):
        cluster, leader = elected_cluster()
        follower = next(n for n in cluster.nodes.values() if n.node_id != leader.node_id)
        self.assertFalse(cluster.propose("nope=1", node_id=follower.node_id))
        self.assertEqual(follower.log, [])

    def test_append_entries_consistency_check(self):
        follower = Node(node_id=1, peer_ids=[0, 2], seed=1)
        follower.log = [LogEntry(1, 1, "a=1")]
        # prev_log_index beyond the end of the follower's log.
        reply = follower.handle(
            Message(
                kind="append_entries", src=0, dst=1, term=2,
                prev_log_index=5, prev_log_term=2,
                entries=(LogEntry(6, 2, "b=2"),),
            )
        )[0]
        self.assertFalse(reply.success)
        # prev entry exists but with a different term.
        reply = follower.handle(
            Message(
                kind="append_entries", src=0, dst=1, term=2,
                prev_log_index=1, prev_log_term=9,
                entries=(LogEntry(2, 2, "b=2"),),
            )
        )[0]
        self.assertFalse(reply.success)
        self.assertEqual([e.command for e in follower.log], ["a=1"])

    def test_conflicting_uncommitted_entry_is_truncated(self):
        follower = Node(node_id=1, peer_ids=[0, 2], seed=1)
        follower.log = [LogEntry(1, 1, "a=1"), LogEntry(2, 1, "b=old")]
        follower.commit_index = 1
        reply = follower.handle(
            Message(
                kind="append_entries", src=0, dst=1, term=2,
                prev_log_index=1, prev_log_term=1,
                entries=(LogEntry(2, 2, "b=new"),),
                leader_commit=2,
            )
        )[0]
        self.assertTrue(reply.success)
        self.assertEqual([e.command for e in follower.log], ["a=1", "b=new"])
        self.assertEqual(follower.commit_index, 2)


class TestPartitionsAndCrashes(unittest.TestCase):
    def test_minority_cannot_commit_majority_can(self):
        cluster, leader = elected_cluster()
        cluster.propose("a=1")
        cluster.tick(4)
        minority = [leader.node_id, (leader.node_id + 1) % 5]
        majority = [n for n in cluster.nodes if n not in minority]
        cluster.partition([minority, majority])

        cluster.propose("b=minority", node_id=leader.node_id)
        cluster.tick(60)
        # Old leader accepted the entry but could not commit it.
        self.assertEqual(cluster.nodes[leader.node_id].commit_index, 1)

        majority_leader = next(
            cluster.nodes[n] for n in majority
            if cluster.nodes[n].role is Role.LEADER
        )
        self.assertGreater(majority_leader.current_term, leader.current_term)
        cluster.propose("b=majority", node_id=majority_leader.node_id)
        cluster.tick(6)
        for n in majority:
            self.assertEqual(cluster.nodes[n].commit_index, 2)
            self.assertEqual(cluster.nodes[n].log[1].command, "b=majority")
        self.assertEqual(cluster.check_invariants(), [])

    def test_healing_overwrites_uncommitted_and_keeps_committed(self):
        cluster, leader = elected_cluster()
        cluster.propose("a=1")
        cluster.tick(4)
        minority = [leader.node_id, (leader.node_id + 1) % 5]
        majority = [n for n in cluster.nodes if n not in minority]
        cluster.partition([minority, majority])
        cluster.propose("b=minority", node_id=leader.node_id)
        cluster.tick(60)
        majority_leader = next(
            cluster.nodes[n] for n in majority
            if cluster.nodes[n].role is Role.LEADER
        )
        cluster.propose("b=majority", node_id=majority_leader.node_id)
        cluster.tick(6)

        cluster.heal()
        cluster.tick(40)
        for node in cluster.nodes.values():
            self.assertEqual([e.command for e in node.log], ["a=1", "b=majority"])
            self.assertEqual(node.commit_index, 2)
        self.assertEqual(len(cluster.leaders()), 1)
        self.assertEqual(cluster.check_invariants(), [])

    def test_leader_crash_elects_replacement_and_restart_catches_up(self):
        cluster, leader = elected_cluster()
        cluster.propose("x=1")
        cluster.tick(4)
        cluster.crash(leader.node_id)
        cluster.tick(60)
        new_leader = cluster.leader()
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader.node_id, leader.node_id)
        self.assertGreater(new_leader.current_term, leader.current_term)

        cluster.propose("y=2")
        cluster.tick(4)
        cluster.restart(leader.node_id)
        cluster.tick(30)
        restarted = cluster.nodes[leader.node_id]
        self.assertEqual([e.command for e in restarted.log], ["x=1", "y=2"])
        self.assertEqual(restarted.commit_index, 2)
        self.assertEqual(cluster.check_invariants(), [])

    def test_restart_keeps_persistent_state(self):
        node = Node(node_id=0, peer_ids=[1, 2], seed=3)
        node.current_term = 4
        node.voted_for = 1
        node.log = [LogEntry(1, 4, "x=1")]
        node.commit_index = 1
        node.crash()
        node.restart()
        self.assertEqual(node.current_term, 4)
        self.assertEqual(node.voted_for, 1)
        self.assertEqual(len(node.log), 1)
        self.assertEqual(node.role, Role.FOLLOWER)
        self.assertEqual(node.commit_index, 0)  # volatile, per the paper

    def test_committed_entries_never_lost_under_chaos(self):
        """Crashes + partitions + proposals; invariants must always hold."""
        cluster, leader = elected_cluster(seed=99)
        cluster.propose("v=0")
        cluster.tick(5)
        committed_snapshot = dict(cluster.committed)
        self.assertTrue(committed_snapshot)

        ids = list(cluster.nodes)
        cluster.partition([ids[:2], ids[2:]])
        cluster.tick(50)
        cluster.heal()
        cluster.tick(50)
        current = cluster.leader()
        self.assertIsNotNone(current)
        cluster.crash(current.node_id)
        cluster.tick(60)
        cluster.restart(current.node_id)
        cluster.tick(60)
        if cluster.leader() is not None:
            cluster.propose("v=final")
            cluster.tick(10)

        self.assertEqual(cluster.check_invariants(), [])
        for index, value in committed_snapshot.items():
            self.assertEqual(cluster.committed[index], value)


class TestDashboard(unittest.TestCase):
    def test_render_shows_leader_log_and_invariants(self):
        cluster, leader = elected_cluster()
        cluster.propose("x=1")
        cluster.tick(4)
        text = render(cluster, "snapshot")
        self.assertIn("LEADER", text)
        self.assertIn("x=1*", text)  # committed marker
        self.assertIn("invariants: OK", text)

    def test_render_shows_partition_and_crash(self):
        cluster, leader = elected_cluster()
        ids = list(cluster.nodes)
        cluster.partition([ids[:2], ids[2:]])
        cluster.crash(ids[0])
        text = render(cluster)
        self.assertIn("PARTITIONED", text)
        self.assertIn("CRASHED", text)


if __name__ == "__main__":
    unittest.main()
