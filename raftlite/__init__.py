"""raftlite — a deterministic Raft consensus simulator (stdlib only)."""

from .cluster import Cluster
from .dashboard import render
from .node import LogEntry, Message, Node, Role

__all__ = ["Cluster", "LogEntry", "Message", "Node", "Role", "render"]
__version__ = "0.1.0"
