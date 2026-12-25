"""ASCII terminal dashboard for a cluster snapshot."""

from __future__ import annotations

from .cluster import Cluster
from .node import Role

_ROLE_MARK = {Role.LEADER: "LEADER  ", Role.CANDIDATE: "CANDIDATE", Role.FOLLOWER: "follower"}


def render(cluster: Cluster, title: str | None = None) -> str:
    lines: list[str] = []
    header = f"raftlite cluster  t={cluster.time}  seed={cluster.seed}"
    if title:
        header = f"{title}  ({header})"
    lines.append(header)
    groups = cluster.partition_groups
    if groups:
        pretty = "  |  ".join("{" + ",".join(map(str, g)) + "}" for g in groups)
        lines.append(f"network: PARTITIONED  {pretty}")
    else:
        lines.append("network: connected")
    lines.append(
        f"{'node':<6}{'role':<11}{'term':<6}{'commit':<8}{'log (* = committed)'}"
    )
    lines.append("-" * 72)
    for node in cluster.nodes.values():
        if not node.alive:
            lines.append(
                f"{node.node_id:<6}{'CRASHED':<11}{node.current_term:<6}"
                f"{node.commit_index:<8}(log retained: {len(node.log)} entries)"
            )
            continue
        cells = []
        for entry in node.log:
            mark = "*" if entry.index <= node.commit_index else " "
            cells.append(f"[{entry.term}:{entry.command}{mark}]")
        log_str = " ".join(cells) if cells else "(empty)"
        lines.append(
            f"{node.node_id:<6}{_ROLE_MARK[node.role]:<11}{node.current_term:<6}"
            f"{node.commit_index:<8}{log_str}"
        )
    problems = cluster.check_invariants()
    if problems:
        lines.append("invariants: VIOLATED")
        lines.extend(f"  ! {p}" for p in problems)
    else:
        lines.append(
            "invariants: OK (one leader/term, log matching, "
            "committed entries preserved)"
        )
    return "\n".join(lines)
