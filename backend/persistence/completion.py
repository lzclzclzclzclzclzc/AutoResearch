"""Report-backed project completion, with durable, idempotent Paper admission."""
import json

from backend.persistence.kinds import ACTIVE_RUN_KINDS, COMPLETION_DOC_KINDS, DocKind

_ACTIVE_TASK_STATUSES = {"pending", "running", "waiting_recovery", "retry_wait"}
_TERMINAL_RUN_STATES = {
    "completed", "succeeded", "failed", "execution_failed",
    "early_stopped", "cancelled", "terminated", "interrupted",
}
_TERMINAL_LIGHT_CPU_STATES = {"completed", "execution_failed", "cancelled", "interrupted"}
_ACTIVE_ARBITRATION_STATUSES = {"requested", "pending", "running", "retry_wait", "decided", "applying"}


def _work_idle(documents):
    lines = documents.get(DocKind.LINE, [])
    if not lines or not all(line.get("phase") == "completed" for line in lines):
        return False
    if any(task.get("status") in _ACTIVE_TASK_STATUSES for task in documents.get(DocKind.TASK, [])):
        return False
    runs = [run for kind in ACTIVE_RUN_KINDS for run in documents.get(kind, [])]
    if any(run.get("state") not in _TERMINAL_RUN_STATES for run in runs):
        return False
    if any(job.get("state") not in _TERMINAL_LIGHT_CPU_STATES for job in documents.get(DocKind.LIGHT_CPU, [])):
        return False
    if any(item.get("status") == "pending" for item in documents.get(DocKind.OUTBOX, [])):
        return False
    if any(req.get("status") in _ACTIVE_ARBITRATION_STATUSES for req in documents.get(DocKind.ARBITRATION_REQUEST, [])):
        return False
    return True


def _has_published_report(documents):
    return any(report.get("status") == "completed" for report in documents.get(DocKind.REPORT, []))


def _control_completion_durable(status, generation):
    return bool(
        status.get("completed")
        and status.get("completion_persisted")
        and not status.get("stopped")
        and status.get("control_generation") == generation
    )


class ProjectCompletionStoreMixin:
    def _completion_context(self, connection, research_id):
        project = self._project(connection, research_id)
        documents = {}
        placeholders = ",".join("?" for _ in COMPLETION_DOC_KINDS)
        for row in connection.execute(
                f"SELECT kind,data FROM documents WHERE research_id=? AND kind IN ({placeholders})",
                (research_id, *COMPLETION_DOC_KINDS)):
            documents.setdefault(row[0], []).append(json.loads(row[1]))
        idle = project["status"] == "running" and _work_idle(documents)
        return project, documents, idle

    def _complete_paused_project(self, research_id, generation, control):
        try:
            control_status = control.status(research_id)
        except Exception:
            return {"status": "awaiting_confirmation_sync"}
        if not _control_completion_durable(control_status, generation):
            return {"status": "not_ready"}
        with self.connect() as connection:
            current, documents, _ = self._completion_context(connection, research_id)
            ready = (current["status"] in {"running", "pausing", "paused"}
                and current["control_generation"] == generation
                and _work_idle(documents)
                and _has_published_report(documents))
        if not ready:
            return {"status": "not_ready"}
        return self._complete_reported_project(research_id, generation, control, receipt=control_status)

    def advance_project_completion(self, research_id, control):
        """Finish only with a published report; otherwise admit one missing Paper.

        This is the common gate for both explicit Boss completion and separately
        finished lines. Failed or cancelled Paper work remains recoverable instead
        of being mistaken for a published report or spawning an unbounded retry.
        """
        from backend.persistence.store import StoreError, now

        project = self.project(research_id)
        if project["status"] not in {"running", "pausing", "paused"}:
            return {"status": "not_ready"}
        generation = project["control_generation"]
        if project["status"] in {"pausing", "paused"}:
            return self._complete_paused_project(research_id, generation, control)
        try:
            allowed = control.allows_progress(research_id, generation)
        except Exception:
            return {"status": "awaiting_confirmation_sync"}
        with self.connect() as connection:
            current, documents, idle = self._completion_context(connection, research_id)
            published = _has_published_report(documents)
        if idle and published:
            # Control arbitrates stop versus completion and acknowledges durable
            # completion before the business projection. Replays cover a DB failure.
            return self._complete_reported_project(research_id, generation, control)
        if (current["status"] in {"pausing", "paused"} and current["control_generation"] == generation
                and _work_idle(documents) and published):
            return self._complete_paused_project(research_id, generation, control)
        if not allowed:
            return {"status": "not_ready"}
        key = f"completion-report:{research_id}:{generation}"
        with self.connect(True) as connection:
            project, documents, idle = self._completion_context(connection, research_id)
            if not idle:
                return {"status": "not_ready"}
            try:
                self.assert_progress(project, generation)
            except StoreError:
                return {"status": "not_ready"}
            if any(report.get("status") == "completed" for report in documents.get(DocKind.REPORT, [])):
                return {"status": "not_ready"}
            papers = [task for task in documents.get(DocKind.TASK, []) if task["kind"] == "paper"]
            if papers:
                error = {"code": "report_missing",
                    "message": "Paper 任务未成功发布报告，请恢复报告任务后完成研究",
                    "task_ids": [task["id"] for task in papers]}
                self._update_project(connection, research_id, status="blocked",
                    blocked_reason="report_missing", error=error)
                self._emit(connection, research_id, "research.blocked",
                    {"reason": "report_missing", "error": error})
                return {"status": "blocked"}
            existing = connection.execute(
                "SELECT * FROM business_operations WHERE unique_key=?", (key,)).fetchone()
            if existing:
                operation = dict(existing)
                candidate = json.loads(operation["payload"])
            else:
                def records(kind):
                    return [json.loads(row[0]) for row in connection.execute(
                        "SELECT data FROM documents WHERE kind=? AND research_id=?", (kind, research_id))]
                candidate = {"generation": generation, "created_at": now(),
                    "snapshot_id": f"{research_id}:completion:{generation}:report",
                    "snapshot": {"source": "automatic_project_completion",
                        "submissions": records(DocKind.SUBMISSION), "verifications": records(DocKind.VERIFICATION),
                        "cycle_history": records(DocKind.CYCLE), "lines": documents[DocKind.LINE],
                        "notice": "全部研究线已结束；系统补建综合报告。仅提交包和验证记录代表已提交成果。"}}
                operation = self._stage(connection, research_id, "completion_report", key, candidate)
        return self._materialize_completion_report(operation, candidate, control)

    def _complete_reported_project(self, research_id, generation, control, *, receipt=None):
        from backend.persistence.store import now

        if receipt is None:
            try:
                receipt = control.complete_project(research_id, control_generation=generation)
            except Exception:
                return {"status": "awaiting_confirmation_sync"}
            if (not receipt.get("completed")
                    or not receipt.get("completion_persisted")
                    or receipt.get("stopped")
                    or ("control_generation" in receipt and receipt["control_generation"] != generation)):
                return {"status": "not_ready"}
        with self.connect(True) as connection:
            project, documents, idle = self._completion_context(connection, research_id)
            can_complete = idle or (project["status"] in {"pausing", "paused"} and _work_idle(documents))
            if (not can_complete or project["control_generation"] != generation
                    or not _has_published_report(documents)):
                return {"status": "not_ready"}
            self._update_project(connection, research_id, status="completed",
                completed_at=receipt.get("completed_at", now()))
            self._emit(connection, research_id, "research.completed", {})
            return {"status": "completed"}

    def _materialize_completion_report(self, operation, candidate, control):
        from backend.persistence.reporting import report_artifacts
        from backend.persistence.store import StoreError, canonical, now

        if operation["status"] == "applied":
            return json.loads(operation["result"])
        research_id, generation = operation["research_id"], candidate["generation"]
        receipt = self._confirm(operation, generation, control)
        if not receipt:
            return {"status": "awaiting_confirmation_sync"}
        try:
            allowed = control.allows_progress(research_id, generation)
        except Exception:
            return {"status": "awaiting_confirmation_sync"}
        with self.connect(True) as connection:
            current = connection.execute(
                "SELECT status,result FROM business_operations WHERE id=?", (operation["id"],)).fetchone()
            if current["status"] == "applied":
                return json.loads(current["result"])
            project, documents, idle = self._completion_context(connection, research_id)
            def settle(status):
                result = {"status": status}
                connection.execute(
                    "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                    (canonical(receipt), canonical(result), now(), operation["id"]))
                return result
            try:
                self.assert_progress(project, generation)
            except StoreError:
                return settle("cancelled")
            # Recheck after confirmation: a stop, resumed line, or explicit Boss
            # report may have won the race. No model work is admitted in that case.
            if not allowed or project["status"] != "running":
                return {"status": "not_ready"}
            if any(report.get("status") == "completed" for report in documents.get(DocKind.REPORT, [])) or any(
                    task["kind"] == "paper" for task in documents.get(DocKind.TASK, [])):
                return settle("superseded")
            if not idle:
                return {"status": "not_ready"}
            snapshot_id, frozen = candidate["snapshot_id"], candidate["snapshot"]
            artifacts = report_artifacts(frozen, lambda identity: self._get(connection, DocKind.ARTIFACT, identity), research_id)
            evidence_ids = [item["id"] for kind in ("submissions", "verifications") for item in frozen[kind]]
            self._put(connection, DocKind.REPORT_SNAPSHOT, snapshot_id, {"snapshot": frozen,
                "evidence_ids": evidence_ids + [artifact["artifact_id"] for artifact in artifacts],
                "artifacts": artifacts}, research_id)
            self._put(connection, DocKind.TASK, snapshot_id, {"kind": "paper", "status": "pending",
                "payload": {"snapshot_id": snapshot_id}, "created_at": candidate["created_at"],
                "attempt": 0, "control_generation": generation,
                "completion_operation_id": operation["id"]}, research_id)
            result = {"status": "report_pending", "task_id": snapshot_id}
            connection.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), operation["id"]))
            self._emit(connection, research_id, "report.requested",
                {"task_id": snapshot_id, "snapshot_id": snapshot_id, "reason": "project_completion"})
            return result
