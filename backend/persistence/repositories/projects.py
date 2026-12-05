"""Project lifecycle, lines, snapshots, and stop-sync persistence repository."""
from __future__ import annotations

import hashlib
import json
from datetime import timedelta

from backend.persistence.event_views import ACTIVITY_FILTER
from backend.persistence.primitives import (
    DEFAULT_TEAM,
    TERMINAL,
    StoreError,
    build_topology,
    canonical,
    new_id,
    now,
    utcnow,
)
from packages.prompts.roles import VERSION as PROMPT_VERSION


class ProjectRepositoryMixin:
    """Repository methods for research projects, lines, snapshots, and stop sync."""

    def _project(self, c, research_id):
        row = c.execute("SELECT data FROM research_projects WHERE id=?", (research_id,)).fetchone()
        if not row:
            raise StoreError("research_not_found", "研究不存在", 404)
        return json.loads(row[0])

    def project(self, research_id):
        with self.connect() as c:
            return self._project(c, research_id)

    def projects(self, include_deleted=False):
        with self.connect() as c:
            query = "SELECT data FROM research_projects"
            if not include_deleted:
                query += " WHERE json_extract(data,'$.deleted_at') IS NULL"
            return [json.loads(r[0]) for r in c.execute(query + " ORDER BY rowid DESC")]

    def set_project_deleted(self, research_id, deleted, request_id):
        def change(c):
            project = self._project(c, research_id)
            if project["status"] not in {"completed", "terminated", "quarantined"}:
                raise StoreError("research_not_finished", "请先终止研究并等待执行退出，再删除记录")
            if bool(project.get("deleted_at")) != deleted:
                project = self._update_project(c, research_id, deleted_at=now() if deleted else None)
                self._emit(
                    c,
                    research_id,
                    "research.record_deleted" if deleted else "research.record_restored",
                    {"title": project["title"]},
                )
            return {
                "research_id": research_id,
                "title": project["title"],
                "deleted": deleted,
                "deleted_at": project.get("deleted_at"),
            }

        return self.idempotent("research_visibility:" + research_id, request_id, {"deleted": deleted}, change)

    def _update_project(self, c, research_id, **changes):
        project = self._project(c, research_id)
        project.update(changes)
        project["version"] += 1
        project["updated_at"] = now()
        c.execute(
            "UPDATE research_projects SET status=?,version=?,data=? WHERE id=?",
            (project["status"], project["version"], canonical(project), research_id),
        )
        return project

    def update_project(self, research_id, **changes):
        with self.connect(True) as c:
            return self._update_project(c, research_id, **changes)

    def create_project(self, payload, *, request_payload=None):
        request_id = payload.get("client_request_id")
        request_hash = payload.get("_client_payload_hash") or hashlib.sha256(canonical(payload).encode()).hexdigest()
        if not request_id:
            raise StoreError("request_id_required", "需要幂等请求 ID", 422)
        with self.connect(True) as c:
            row = c.execute("SELECT data FROM research_projects WHERE client_request_id=?", (request_id,)).fetchone()
            if row:
                existing = json.loads(row[0])
                if existing.get("request_hash") and existing["request_hash"] != request_hash:
                    # Old API requests included the retired profile in their hash.
                    # Rebuild only that historical shape, before team/path normalization.
                    profile = existing.get("config_snapshot", {}).get("resource_profile_id")
                    legacy_hash = None
                    if request_payload is not None and profile is not None:
                        legacy_payload = {**request_payload, "resource_profile_id": profile}
                        legacy_hash = hashlib.sha256(canonical(legacy_payload).encode()).hexdigest()
                    if existing["request_hash"] != legacy_hash:
                        raise StoreError("idempotency_conflict", "同一创建请求 ID 不能用于不同研究内容")
                return existing
            team = {**DEFAULT_TEAM, **(self._get(c, "settings", "team") or {}), **payload.get("team", {})}
            team.pop("id", None)
            duration = payload.get("max_runtime_seconds", team["max_runtime_seconds"])
            team["max_runtime_seconds"] = duration
            research_id = new_id("research")
            provider_id = payload.get("provider_config_id", "deepseek-default")
            provider = self._get(c, "provider", provider_id)
            if not provider:
                raise StoreError("provider_not_found", "模型配置不存在", 422)
            project = {
                "id": research_id,
                "research_id": research_id,
                "title": payload.get("title") or "未命名研究",
                "request_hash": request_hash,
                "topic": payload["topic"],
                "description": payload.get("description", ""),
                "status": "created",
                "mode": payload.get("mode", "live"),
                "version": 1,
                "created_at": now(),
                "started_at": None,
                "deadline_at": None,
                "max_runtime_seconds": duration,
                "control_generation": 1,
                "stop_reason": None,
                "memory_version": 0,
                "provider_config_id": provider_id,
                "credential_version": provider.get("credential_version", 0),
                "workspace_path": payload.get("workspace_path"),
                "config_snapshot": {
                    "team": team,
                    "provider": provider,
                    "graph_version": "3",
                    "tool_policy_version": "2",
                    "prompt_version": PROMPT_VERSION,
                },
            }
            c.execute(
                "INSERT INTO research_projects VALUES (?,?,?,?,?)",
                (research_id, request_id, project["status"], 1, canonical(project)),
            )
            topology = build_topology(team)
            self._put(c, "topology", research_id, topology, research_id)
            for node in topology["nodes"]:
                if node["type"] != "group":
                    self._put(c, "agent", f"{research_id}:{node['id']}", node["data"], research_id)
            for i in range(1, team["n"] + 1):
                line_id = f"line-{i:02d}"
                self._put(
                    c,
                    "line",
                    f"{research_id}:{line_id}",
                    {
                        "line_id": line_id,
                        "title": f"研究线 {i}",
                        "direction_epoch": 1,
                        "phase": "awaiting_boss",
                        "completed_verify_rounds": 0,
                        "k": team["k"],
                        "cycle_id": None,
                        "exploration_group_id": f"{line_id}/exploration",
                        "critic_group_id": f"{line_id}/critic",
                        "implementation_agent_id": f"{line_id}/implementation",
                        "verify_agent_id": f"{line_id}/verify",
                    },
                    research_id,
                )
            self._emit(
                c,
                research_id,
                "research.created",
                {"mode": project["mode"], "title": project["title"], "topic": project["topic"]},
            )
            self._put(
                c,
                "task",
                f"{research_id}:supervisor",
                {
                    "kind": "supervisor",
                    "payload": {},
                    "status": "pending",
                    "created_at": now(),
                    "idempotency_key": f"{research_id}:supervisor",
                    "attempt": 0,
                },
                research_id,
            )
            return project

    def start_project(self, research_id):
        with self.connect(True) as c:
            p = self._project(c, research_id)
            if p["started_at"]:
                return p
            if p["status"] in TERMINAL:
                raise StoreError("research_stopped", "研究已停止")
            start = utcnow()
            p = self._update_project(
                c,
                research_id,
                started_at=start.isoformat().replace("+00:00", "Z"),
                deadline_at=(start + timedelta(seconds=p["max_runtime_seconds"])).isoformat().replace("+00:00", "Z"),
                status="running",
            )
            self._emit(c, research_id, "research.started", {"deadline_at": p["deadline_at"]})
            return p

    def lines(self, research_id):
        return self.list("line", research_id)

    def update_line(self, research_id, line_id, **changes):
        with self.connect(True) as c:
            key = f"{research_id}:{line_id}"
            line = self._get(c, "line", key)
            if not line:
                raise StoreError("line_not_found", "研究线不存在", 404)
            result = self._put(c, "line", key, {**line, **changes}, research_id)
            if "phase" in changes:
                self._emit(c, research_id, "line.phase_changed", changes, line_id=line_id)
            return result

    def _snapshot_temporal(self, c, research_id):
        creation_events = [
            json.loads(r[0])
            for r in c.execute(
                "SELECT data FROM events WHERE research_id=? "
                "AND json_extract(data,'$.type') IN ('submission.created','verification.completed','report.completed','experiment.started') "
                "ORDER BY seq",
                (research_id,),
            )
        ]
        temporal = {}
        for event in creation_events:
            for reference in ("submission_id", "submission_version_id", "report_id", "experiment_run_id", "run_id"):
                identity = event["payload"].get(reference)
                if identity:
                    temporal.setdefault(identity, {"created_at": event["occurred_at"], "created_event_seq": event["seq"]})
        return temporal

    def _snapshot_message_counts(self, c, research_id):
        node_counts = {
            row["identity"]: {"message_count": row["message_count"], "latest_message_seq": row["latest_message_seq"]}
            for row in c.execute(
                """
                WITH involved AS (
                  SELECT cursor,json_extract(data,'$.sender.id') AS identity,CAST(COALESCE(json_extract(data,'$.latest_event_seq'),json_extract(data,'$.event_seq')) AS INTEGER) AS seq
                    FROM messages WHERE research_id=?
                  UNION
                  SELECT m.cursor,json_extract(r.value,'$.id'),CAST(COALESCE(json_extract(m.data,'$.latest_event_seq'),json_extract(m.data,'$.event_seq')) AS INTEGER)
                    FROM messages m,json_each(m.data,'$.recipients') r WHERE m.research_id=?
                ), expanded AS (
                  SELECT cursor,identity,seq FROM involved
                  UNION
                  SELECT cursor,substr(identity,1,instr(identity,'/member-')-1),seq FROM involved WHERE instr(identity,'/member-')>0
                ) SELECT identity,COUNT(*) AS message_count,COALESCE(MAX(seq),0) AS latest_message_seq
                  FROM expanded WHERE identity IS NOT NULL GROUP BY identity
                """,
                (research_id, research_id),
            )
        }
        edge_counts = {
            row["identity"]: {"message_count": row["message_count"], "latest_message_seq": row["latest_message_seq"]}
            for row in c.execute(
                """SELECT json_extract(data,'$.edge_id') AS identity,COUNT(*) AS message_count,
                    COALESCE(MAX(CAST(COALESCE(json_extract(data,'$.latest_event_seq'),json_extract(data,'$.event_seq')) AS INTEGER)),0) AS latest_message_seq
                    FROM messages WHERE research_id=? AND json_extract(data,'$.edge_id') IS NOT NULL GROUP BY identity""",
                (research_id,),
            )
        }
        return node_counts, edge_counts

    def _snapshot_topology_and_agents(self, c, research_id, by_kind):
        executions = by_kind.get("execution", []) + by_kind.get("agent_execution", [])
        latest_execution = {}
        for execution in sorted(executions, key=lambda x: x.get("started_at", x.get("created_at", ""))):
            latest_execution[execution.get("agent_id")] = execution
        agents = [
            {**agent, "status": latest_execution.get(agent.get("agent_id"), {}).get("status", agent.get("status", "idle"))}
            for agent in by_kind.get("agent", [])
        ]
        node_counts, edge_counts = self._snapshot_message_counts(c, research_id)
        for agent in agents:
            agent.update(node_counts.get(agent.get("agent_id"), {"message_count": 0, "latest_message_seq": 0}))
        topology = (by_kind.get("topology") or [{}])[0]
        for node in topology.get("nodes", []):
            agent = next((a for a in agents if a.get("agent_id") == node["id"]), None)
            if agent:
                node["data"]["status"] = agent["status"]
            node["data"].update(node_counts.get(node["id"], {"message_count": 0, "latest_message_seq": 0}))
            if node["type"] == "group":
                children = [a["status"] for a in agents if a.get("agent_id", "").startswith(node["id"] + "/member-")]
                node["data"]["status"] = (
                    "running"
                    if any(status in {"running", "registered"} for status in children)
                    else "failed"
                    if "failed" in children
                    else "completed"
                    if children and all(status == "completed" for status in children)
                    else "idle"
                )
        for edge in topology.get("edges", []):
            edge.setdefault("data", {}).update(edge_counts.get(edge["id"], {"message_count": 0, "latest_message_seq": 0}))
        return topology, agents

    def _snapshot_runs_and_submissions(self, by_kind, temporal):
        runs = {}
        for run in by_kind.get("run", []) + by_kind.get("experiment_run", []):
            identity = run.get("experiment_run_id", run.get("run_id", run.get("id")))
            runs[identity] = {
                **temporal.get(identity, {}),
                **run,
                "id": identity,
                "run_id": identity,
                "status": run.get("state", run.get("status")),
            }
        verifications = by_kind.get("verification", [])
        for verification in verifications:
            for run_id in verification.get("run_ids", []):
                if run_id in runs:
                    runs[run_id]["observation"] = verification.get("scientific_observation")
                    runs[run_id]["verification_status"] = "passed" if verification["passed"] else "failed"
        submissions = []
        for submission in by_kind.get("submission", []):
            reports = [v for v in verifications if v.get("submission_version_id") == submission["id"]]
            archives = [a for a in by_kind.get("submission_archive", []) if a.get("submission_id") == submission["id"]]
            timestamps = temporal.get(submission["id"], {})
            if not timestamps:
                dates = [a.get("created_at") for a in submission.get("artifacts", []) if a.get("created_at")]
                if dates:
                    timestamps = {"created_at": max(dates)}
            projection = {**timestamps, **submission, "verifications": reports, "manifest_status": submission.get("status")}
            if reports:
                projection["verification_status"] = "passed" if reports[-1]["passed"] else "failed"
            elif archives:
                projection["verification_status"] = "verification_pending"
            submissions.append(projection)
        return runs, verifications, submissions

    def snapshot(self, research_id):
        with self.connect() as c:
            c.execute("BEGIN")
            project = self._project(c, research_id)
            docs = list(c.execute("SELECT kind,data FROM documents WHERE research_id=? ORDER BY rowid", (research_id,)))
            seq = c.execute("SELECT COALESCE(MAX(seq),0) FROM events WHERE research_id=?", (research_id,)).fetchone()[0]
            recent = [
                json.loads(r[0])
                for r in c.execute(
                    f"SELECT data FROM events WHERE research_id=? AND {ACTIVITY_FILTER} ORDER BY seq DESC LIMIT 50",
                    (research_id,),
                )
            ][::-1]
            activity_count = c.execute(
                f"SELECT COUNT(*) FROM events WHERE research_id=? AND {ACTIVITY_FILTER}",
                (research_id,),
            ).fetchone()[0]
            temporal = self._snapshot_temporal(c, research_id)
            by_kind = {}
            for row in docs:
                by_kind.setdefault(row["kind"], []).append(json.loads(row["data"]))
            topology, agents = self._snapshot_topology_and_agents(c, research_id, by_kind)
            runs, verifications, submissions = self._snapshot_runs_and_submissions(by_kind, temporal)
            return {
                "project": project,
                "topology": topology,
                "lines": by_kind.get("line", []),
                "agents": agents,
                "recent_events": recent,
                "snapshot_seq": seq,
                "activity_event_count": activity_count,
                "executions": by_kind.get("execution", []),
                "runs": list(runs.values()),
                "submissions": submissions,
                "reports": [{**temporal.get(report["id"], {}), **report} for report in by_kind.get("report", [])],
                "memory": by_kind.get("memory_node", []),
                "verification_reports": verifications,
                "submission_archives": by_kind.get("submission_archive", []),
                "tasks": by_kind.get("task", []),
                "operations": self._operations(c, research_id),
            }

    def sync_stop(self, research_id, status):
        stop_id = status.get("stop_id")
        if not stop_id:
            return False
        with self.connect(True) as c:
            existing = c.execute("SELECT 1 FROM stop_sync WHERE research_id=? AND stop_id=?", (research_id, stop_id)).fetchone()
            p = self._project(c, research_id)
            if p["status"] in {"completed", "quarantined"}:
                return False
            if p["status"] == "terminated":
                return bool(existing)
            if not existing:
                c.execute("INSERT INTO stop_sync VALUES(?,?)", (research_id, stop_id))
                p = self._update_project(
                    c,
                    research_id,
                    status="terminating",
                    stop_id=stop_id,
                    stop_reason=status.get("reason", "user_requested"),
                    stop_requested_at=status.get("stop_requested_at", status.get("requested_at", now())),
                    control_generation=p["control_generation"] + 1,
                )
                self._emit(c, research_id, "research.terminating", {"stop_id": stop_id, "reason": p["stop_reason"]})
                for kind in ("task", "outbox"):
                    for row in c.execute("SELECT id,data FROM documents WHERE kind=? AND research_id=?", (kind, research_id)).fetchall():
                        value = json.loads(row["data"])
                        if value.get("status") in {"pending", "running", "waiting_recovery", "retry_wait"}:
                            self._put(c, kind, row["id"], {**value, "status": "cancelled"}, research_id)
                self._cancel_recovery(c, research_id, reason="research_stopped")
            # Resource allocations must be reconciled before reporting full termination.
            active = [json.loads(r[0]) for r in c.execute("SELECT data FROM documents WHERE kind='allocation' AND research_id=?", (research_id,))]
            light_jobs = [json.loads(r[0]) for r in c.execute("SELECT data FROM documents WHERE kind='light_cpu' AND research_id=?", (research_id,))]
            for message_row in c.execute(
                "SELECT * FROM messages WHERE research_id=? AND json_extract(data,'$.streaming_message')=1 AND json_extract(data,'$.status')='streaming'",
                (research_id,),
            ).fetchall():
                message = json.loads(message_row["data"])
                self._complete_stream(c, message_row, message["content_markdown"], "interrupted", message_row["source_system"], None, {})
            pending = status.get("unfinished", status.get("pending", status.get("active_executions", [])))
            execution_stopped = status.get("execution_stopped", status.get("stopped", False) and not pending)
            if (
                p["status"] != "terminated"
                and not pending
                and execution_stopped
                and all(a.get("state") in {"released", "expired"} for a in active)
                and all(job.get("state") in {"completed", "execution_failed", "cancelled", "interrupted"} for job in light_jobs)
            ):
                terminated_at = now()
                self._update_project(c, research_id, status="terminated", terminated_at=terminated_at)
                self._emit(
                    c,
                    research_id,
                    "research.terminated",
                    {
                        "stop_id": stop_id,
                        "reason": p.get("stop_reason", status.get("reason", "user_requested")),
                        "terminated_at": terminated_at,
                    },
                )
            return True
