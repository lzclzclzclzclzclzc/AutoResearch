"""Shared persistence primitives, domain constants, and topology builder."""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def now() -> str:
    return utcnow().isoformat().replace("+00:00", "Z")


def new_id(prefix: str = "") -> str:
    return f"{prefix + '-' if prefix else ''}{uuid.uuid4().hex}"


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


class StoreError(Exception):
    def __init__(self, code: str, message: str, status: int = 409):
        self.code, self.message, self.status = code, message, status
        super().__init__(message)


class _DispatchDeferred(Exception):
    def __init__(self, state, reason):
        self.state, self.reason = state, reason


TERMINAL = {"terminating", "terminated", "completed", "quarantined"}
DEFAULT_TEAM = {
    "n": 2,
    "m1": 2,
    "m2": 2,
    "k": 3,
    "boss_members": 3,
    "max_runtime_seconds": 3600,
    "model_concurrency": 4,
    "experiment_concurrency": 1,
    "watchdog_interval_minutes": 10,
}


def build_topology(team):
    nodes, edges = [], []
    names = {
        "exploration": "探索组",
        "critic": "评审组",
        "implementation": "实施",
        "verify": "验证",
        "boss": "Boss 决策组",
        "organizer": "资源协调",
        "paper": "阶段报告",
    }

    def node(id, role, label=None, parent=None, **data):
        value = {
            "id": id,
            "type": "group" if role in {"exploration", "critic", "boss"} else "agent",
            "data": {"agent_id": id, "role": role, "label": label or names.get(role, role), "status": "idle", **data},
            "position": {"x": 0, "y": 0},
        }
        if parent:
            value["parentId"] = parent
            value["extent"] = "parent"
        nodes.append(value)

    def edge(source, target, label):
        edges.append({"id": f"{source}->{target}", "source": source, "target": target, "label": label, "data": {"status": "idle"}})

    node("boss", "boss", member_count=team["boss_members"])
    for i in range(1, team["boss_members"] + 1):
        node(f"boss/member-{i:02d}", "boss_member", f"Boss {i}", "boss")
    node("organizer", "organizer", machine_shared=True)
    node("paper", "paper")
    node("watchdog", "watchdog", "Watch Dog")
    edge("boss", "paper", "报告任务")
    for n in range(1, team["n"] + 1):
        line = f"line-{n:02d}"
        for role, count in (("exploration", team["m1"]), ("critic", team["m2"])):
            group = f"{line}/{role}"
            node(group, role, f"{names[role]} {n}", line_id=line, member_count=count)
            for m in range(1, count + 1):
                node(f"{group}/member-{m:02d}", f"{role}_member", f"{names[role][:-1]} {m}", group, line_id=line)
        node(f"{line}/implementation", "implementation", f"实施 {n}", line_id=line)
        node(f"{line}/verify", "verify", f"验证 {n}", line_id=line)
        for source, target, label in (
            ("boss", f"{line}/exploration", "研究任务"),
            (f"{line}/exploration", f"{line}/critic", "方案与质疑"),
            (f"{line}/critic", f"{line}/implementation", "冻结方案"),
            (f"{line}/implementation", "organizer", "申请与授权"),
            (f"{line}/implementation", f"{line}/verify", "送验"),
            (f"{line}/verify", "boss", "验证汇报"),
            (f"{line}/verify", f"{line}/exploration", "修订意见"),
        ):
            edge(source, target, label)
    return {"nodes": nodes, "edges": edges, "agent_count": team["n"] * (team["m1"] + team["m2"] + 2) + team["boss_members"] + 3}
