"""Durable task retry and project liveness; no model or control calls in transactions."""
from datetime import datetime, timedelta, timezone

from backend.persistence.kinds import ACTIVE_RUN_KINDS, DocKind, LIVENESS_DOC_KINDS


class RuntimeRecoveryStoreMixin:
    def _retry_failed_tasks(self, c, research_id):
        """Human retry refreshes externally blocked or exhausted arbitration scenes."""
        from backend.persistence.store import now
        project = self._project(c, research_id)
        self.assert_progress(project)
        tasks = self._list(c, DocKind.TASK, research_id)
        if ((project.get("error") or {}).get("code") == "report_missing"
                and not any(task["kind"] == "paper" and task["status"] in
                    {"pending", "running", "retry_wait", "waiting_recovery", "failed", "blocked"} for task in tasks)):
            # A completed graph would just replay its cached result. Preserve
            # terminal history and give an explicit human retry a fresh thread.
            papers = [task for task in tasks if task["kind"] == "paper"
                and task["id"] in project["error"].get("task_ids", [])]
            if papers and not any(report.get("status") == "completed" for report in self._list(c, DocKind.REPORT, research_id)):
                prior = papers[-1]
                task_id = prior["id"] + ":report-retry"
                if not self._get(c, DocKind.TASK, task_id):
                    self._put(c, DocKind.TASK, task_id, {"kind": "paper", "payload": prior["payload"],
                        "status": "pending", "created_at": now(), "attempt": 0,
                        "control_generation": project["control_generation"], "report_retry_of": prior["id"]}, research_id)
                    self._emit(c, research_id, "task.report_retry", {"task_id": task_id, "prior_task_id": prior["id"]})
        for task in tasks:
            if task["status"] not in {"failed", "blocked"}:
                continue
            changes = {"status": "pending", "owner": None, "error": None,
                "last_error": task.get("error")}
            if (task.get("error") or {}).get("code") in {"arbitration_needs_external_input", "arbitration_exhausted"}:
                changes.update(recovery_generation=task.get("recovery_generation", 0) + 1,
                    recovery_marker=None, dependency_recovery_id=None, recovery_outcome=None)
                event = "task.arbitration_retry" if (task.get("error") or {}).get("code") == "arbitration_exhausted" else "task.external_input_retry"
                self._emit(c, research_id, event, {"task_id": task["id"],
                    "recovery_generation": changes["recovery_generation"]})
            elif (task.get("error") or {}).get("code") in {"model_response_invalid", "model_execution_failed"}:
                changes["recovery_generation"] = task.get("recovery_generation", 0) + 1
                self._emit(c, research_id, "task.model_retry", {"task_id": task["id"],
                    "recovery_generation": changes["recovery_generation"]})
            self._put(c, DocKind.TASK, task["id"], {**task, **changes}, research_id)

    def retry_failed_tasks(self, research_id):
        """Human retry refreshes externally blocked or exhausted arbitration scenes."""
        with self.connect(True) as c:
            return self._retry_failed_tasks(c, research_id)

    def effective_boss_task_id(self, task_id):
        while revision := self.get(DocKind.BOSS_RECONSIDERATION, task_id):
            task_id = revision["replacement_task"]["id"]
        return task_id

    def complete_model_turn(self, execution_key, output, *, payload, fields=None, session_id=None):
        """Cache the result, session history and completion event as one fact."""
        from backend.persistence.store import now
        from packages.contracts.research import digest
        with self.connect(True) as c:
            execution = self._get(c, DocKind.EXECUTION, execution_key)
            if execution["status"] == "completed":
                return execution
            rid = execution["research_id"]
            result = self._put(c, DocKind.EXECUTION, execution_key, {**execution, **(fields or {}),
                "status": "completed", "output": output, "completed_at": now()}, rid)
            if session_id:
                session = self._get(c, DocKind.DSH_SESSION, session_id)
                # The locked profile's Organizer session is machine-wide. Keep
                # its original owner; the execution and event still belong to rid.
                shared_organizer = (execution.get("agent_id") == session.get("agent_id") == "organizer"
                    and session_id == digest(["machine", "organizer", 1, "1"])[:32]
                    and execution.get("session_id") == session.get("session_id") == "ar-" + session_id)
                owner = session.get("research_id") if shared_organizer else rid
                self._put(c, DocKind.DSH_SESSION, session_id, {**session, "has_history": True}, owner)
            self._emit(c, rid, "agent.completed", payload, agent_id=execution["agent_id"],
                execution_id=execution["execution_attempt_id"], task_id=execution["task_id"])
            return result

    def retry_task(self, task_id, code, message, *, delay_seconds=1):
        from backend.persistence.store import now
        with self.connect(True) as c:
            task = self._get(c, DocKind.TASK, task_id)
            if not task or task["status"] in {"completed", "cancelled", "waiting_recovery"}:
                return task
            project = self._project(c, task["research_id"])
            self.assert_progress(project, task.get("control_generation"))
            result = self._put(c, DocKind.TASK, task_id, {**task, "status": "retry_wait", "owner": None,
                "error": None, "last_error": task.get("error") or {"code": code, "message": message},
                "execution_phase": "retry_wait", "infrastructure_retries": task.get("infrastructure_retries", 0) + 1,
                "retry_not_before": (datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)).isoformat().replace("+00:00", "Z")}, task["research_id"])
            line_id = task.get("payload", {}).get("line_id")
            if line_id:
                key = f"{task['research_id']}:{line_id}"
                line = self._get(c, DocKind.LINE, key)
                if line and not line.get("finish_requested"):
                    self._put(c, DocKind.LINE, key, {**line, "phase": "retry_wait", "error": None}, task["research_id"])
                    self._emit(c, task["research_id"], "line.phase_changed", {"phase": "retry_wait"}, line_id=line_id)
            self._emit(c, task["research_id"], "task.retry_wait", {"task_id": task_id, "code": code,
                "message": message, "retry_not_before": result["retry_not_before"]}, line_id=line_id)
            return result

    def reconcile_project_liveness(self, research_id):
        """An idle set of failed lines is blocked, even if the Worker is alive."""
        import json
        active_run_states = {"starting", "running", "registered", "reconciling", "stopping"}
        active_light_cpu_states = {
            "starting", "preparing", "prepared", "claimed",
            "running", "stopping", "reconciling", "finalizing",
        }
        with self.connect(True) as c:
            project = self._project(c, research_id)
            aggregate_block = project.get("blocked_reason") == "all_lines_blocked" and (project.get("error") or {}).get("code") == "all_lines_blocked"
            report_block = project.get("blocked_reason") == "report_missing" and (project.get("error") or {}).get("code") == "report_missing"
            if project["status"] != "running" and not (project["status"] == "blocked" and (aggregate_block or report_block)):
                return project
            self.assert_progress(project)
            placeholders = ",".join("?" for _ in LIVENESS_DOC_KINDS)
            docs = [(row[0], json.loads(row[1])) for row in c.execute(
                f"SELECT kind,data FROM documents WHERE research_id=? AND kind IN ({placeholders})",
                (research_id, *LIVENESS_DOC_KINDS),
            )]
            tasks = [v for k, v in docs if k == DocKind.TASK]
            lines = [v for k, v in docs if k == DocKind.LINE]
            reports = [v for k, v in docs if k == DocKind.REPORT]
            live = (
                any(t.get("status") in {"pending", "running", "retry_wait"} for t in tasks)
                or any(k in ACTIVE_RUN_KINDS and v.get("state") in active_run_states for k, v in docs)
                or any(k == DocKind.LIGHT_CPU and v.get("state") in active_light_cpu_states for k, v in docs)
            )
            report_retry = report_block and any(task.get("kind") == "paper"
                and task.get("status") in {"pending", "running", "retry_wait"} for task in tasks)
            report_recovered = report_block and any(report.get("status") == "completed"
                for report in reports)
            if (aggregate_block and live) or report_retry or report_recovered:
                result = self._update_project(c, research_id, status="running", blocked_reason=None, error=None)
                self._emit(c, research_id, "research.resumed", {"reason": "automatic_recovery", "deadline_at": project.get("deadline_at")})
                return result
            if not live and lines and all(line["phase"] in {"blocked", "completed", "waiting_dependencies"} for line in lines) and any(line["phase"] != "completed" for line in lines):
                details = [{"line_id": line["line_id"], "phase": line["phase"], "error": line.get("error")} for line in lines if line["phase"] != "completed"]
                if aggregate_block:
                    return project
                error = {"code": "all_lines_blocked", "message": "所有未完成研究线均已阻塞，当前没有可执行任务", "lines": details}
                result = self._update_project(c, research_id, status="blocked", blocked_reason="all_lines_blocked", error=error)
                self._emit(c, research_id, "research.blocked", {"reason": "all_lines_blocked", "error": error})
                return result
            return project
