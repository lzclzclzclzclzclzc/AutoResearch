"""Task queue, business operations confirmation/recovery, verification, and Boss effects."""
from __future__ import annotations

import hashlib
import json

from backend.persistence.primitives import StoreError, canonical, new_id, now
from backend.persistence.resilience import is_storage_busy


class TaskRepositoryMixin:
    """Repository methods for task scheduling, confirmed business operations, and Boss effects."""

    def add_task(self, research_id, kind, payload, idempotency_key=None):
        task_id = idempotency_key or new_id("task")
        with self.connect(True) as c:
            existing = self._get(c, "task", task_id)
            if existing:
                return existing
            return self._put(
                c,
                "task",
                task_id,
                {"kind": kind, "payload": payload, "status": "pending", "created_at": now(), "attempt": 0},
                research_id,
            )

    def pending_tasks(self, limit=100):
        eligible = {p["id"] for p in self.projects() if p["status"] in {"created", "queued", "running"}}
        queues = {}
        for task in self.list("task"):
            if task["research_id"] in eligible and (
                task["status"] == "pending" or task["status"] == "retry_wait" and task.get("retry_not_before", "") <= now()
            ):
                queues.setdefault(task["research_id"], []).append(task)
        result = []
        while queues and len(result) < limit:
            for rid in list(queues):
                result.append(queues[rid].pop(0))
                if not queues[rid]:
                    del queues[rid]
                if len(result) >= limit:
                    break
        return result

    def claim_task(self, task_id, owner):
        with self.connect(True) as c:
            t = self._get(c, "task", task_id)
            if not t or t["status"] not in {"pending", "retry_wait"}:
                return None
            if t["status"] == "retry_wait" and t.get("retry_not_before", "") > now():
                return None
            return self._put(
                c,
                "task",
                task_id,
                {**t, "status": "running", "owner": owner, "claimed_at": now(), "attempt": t.get("attempt", 0) + 1},
                t["research_id"],
            )

    def finish_task(self, task_id, result=None, error=None):
        return self.patch(
            "task",
            task_id,
            status="failed" if error else "completed",
            result=result,
            error=error,
            completed_at=now(),
        )

    def _operations(self, c, research_id):
        return [
            {"id": r["id"], "kind": r["kind"], "status": r["status"]}
            for r in c.execute("SELECT id,kind,status FROM business_operations WHERE research_id=?", (research_id,))
        ]

    def _stage(self, c, research_id, kind, unique_key, payload):
        existing = c.execute("SELECT * FROM business_operations WHERE unique_key=?", (unique_key,)).fetchone()
        if existing:
            if existing["content_hash"] != hashlib.sha256(canonical(payload).encode()).hexdigest():
                raise StoreError("idempotency_conflict", "同一业务操作不能提交不同内容")
            return dict(existing)
        operation = {
            "id": new_id("operation"),
            "research_id": research_id,
            "kind": kind,
            "unique_key": unique_key,
            "content_hash": hashlib.sha256(canonical(payload).encode()).hexdigest(),
            "payload": canonical(payload),
            "status": "pending_control_confirmation",
            "receipt": None,
            "result": None,
            "updated_at": now(),
        }
        c.execute(
            "INSERT INTO business_operations(id,research_id,kind,unique_key,content_hash,payload,status,receipt,result,updated_at) "
            "VALUES(:id,:research_id,:kind,:unique_key,:content_hash,:payload,:status,:receipt,:result,:updated_at)",
            operation,
        )
        return operation

    def _confirm(self, operation, generation, control):
        try:
            receipt = control.confirm_operation(
                operation["research_id"], operation["id"], operation["content_hash"], generation
            )
        except Exception:
            return None
        if not receipt or not receipt.get("persisted", receipt.get("receipt_persisted", False)):
            return None
        if (
            receipt.get("operation_id") != operation["id"]
            or receipt.get("content_hash") != operation["content_hash"]
            or receipt.get("research_id") != operation["research_id"]
            or not receipt.get("control_epoch")
            or not isinstance(receipt.get("control_seq"), int)
            or receipt["control_seq"] < 1
        ):
            raise StoreError("invalid_control_receipt", "控制确认回执与候选不匹配")
        return receipt

    def _apply_recovered_operation(self, c, operation, payload, receipt, allowed, result):
        rid, kind = operation["research_id"], operation["kind"]
        project = self._project(c, rid)
        projection = None
        if kind == "verification":
            cycle = self._get(c, "cycle", payload["cycle_id"])
            if cycle is None or cycle.get("completed_verify_rounds", 0) != payload["base_round"]:
                c.execute(
                    "UPDATE business_operations SET status='recovery_conflict',receipt=?,updated_at=? WHERE id=?",
                    (canonical(receipt), now(), operation["id"]),
                )
                result["conflicts"].append(operation["id"])
                return
            report, round_no = payload["report"], payload["base_round"] + 1
            route = "boss" if round_no >= cycle["k"] or report["passed"] else "exploration_and_critic"
            projection = {
                "operation_id": operation["id"],
                "route": route,
                "round_no": round_no,
                "reason": "periodic_report" if round_no >= cycle["k"] else "verification_passed" if report["passed"] else "revision_required",
                "passed": report["passed"],
                "cycle_id": payload["cycle_id"],
                "submission_version_id": payload["submission_version_id"],
            }
            self._put(
                c,
                "cycle",
                payload["cycle_id"],
                {**cycle, "completed_verify_rounds": round_no, "status": ("waiting_boss" if route == "boss" else "active") if allowed else "stopped"},
                rid,
            )
            self._put(c, "verification", operation["id"], {**report, **projection, "receipt": receipt}, rid)
            recipients = (
                [{"type": "group", "id": "boss"}]
                if route == "boss"
                else [{"type": "group", "id": f"{cycle['line_id']}/exploration"}, {"type": "group", "id": f"{cycle['line_id']}/critic"}]
            )
            self._put(
                c,
                "outbox",
                operation["id"],
                {
                    "status": "pending" if allowed else "cancelled",
                    "recipients": recipients,
                    "payload": projection,
                    "control_generation": payload["generation"],
                },
                rid,
            )
            self._emit(
                c,
                rid,
                "verification.completed",
                {**projection, "historical": not allowed},
                line_id=cycle.get("line_id"),
                cycle_id=payload["cycle_id"],
            )
        elif kind == "boss_decision":
            decision_id = operation["unique_key"][len("boss:") :]
            projection = self._put(
                c,
                "boss_decision",
                decision_id,
                {**payload, "decision_id": decision_id, "receipt": receipt, "status": "applied"},
                rid,
            )
            self._emit(c, rid, "boss.decision_created", {**projection, "historical": not allowed})
        elif kind == "memory":
            if project.get("memory_version", 0) != payload["base_memory_version"]:
                c.execute(
                    "UPDATE business_operations SET status='recovery_conflict',receipt=?,updated_at=? WHERE id=?",
                    (canonical(receipt), now(), operation["id"]),
                )
                result["conflicts"].append(operation["id"])
                return
            version = payload["base_memory_version"] + 1
            for index, update in enumerate(payload["updates"]):
                node_id = update.get("node_id") or f"{operation['id']}:{index}"
                value = {
                    **update,
                    "node_id": node_id,
                    "memory_version": version,
                    "boss_decision_id": payload["boss_decision_id"],
                    "created_at": receipt.get("confirmed_at", now()),
                    "receipt": receipt,
                }
                self._put(c, "memory_node", f"{rid}:{node_id}", value, rid)
                self._put(c, "memory_version", f"{rid}:{node_id}:{version}", value, rid)
            self._update_project(c, rid, memory_version=version)
            projection = {"memory_version": version, "status": "applied"}
            self._emit(c, rid, "memory.version_created", {**projection, "historical": not allowed})
        elif kind == "report":
            report_id = operation["unique_key"][len("report:") :]
            projection = self._put(c, "report", report_id, {**payload, "receipt": receipt, "status": "completed"}, rid)
            self._emit(
                c,
                rid,
                "report.completed",
                {"report_id": report_id, "artifact_id": payload.get("artifact_id"), "historical": not allowed},
            )
        if projection is not None:
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(projection), now(), operation["id"]),
            )
            result["applied"].append(operation["id"])
        else:
            result["pending"].append(operation["id"])

    def recover_confirmed_operations(self, control):
        """Replay durable receipts without creating confirmations or model work.

        In particular, a stop must not discard a report that was durably confirmed
        before that stop merely because its business projection could not commit.
        Unconfirmed candidates remain diagnostic history and never affect counters.
        """
        with self.connect() as c:
            operations = [
                dict(row)
                for row in c.execute(
                    "SELECT * FROM business_operations WHERE status='pending_control_confirmation' ORDER BY rowid"
                )
            ]
        result = {"applied": [], "pending": [], "conflicts": []}

        class _ReceiptOnly:
            def __init__(self, receipt):
                self._receipt = receipt

            def confirm_operation(self, *_args, **_kwargs):
                return self._receipt

            def allows_progress(self, *args, **kwargs):
                return control.allows_progress(*args, **kwargs)

        for operation in operations:
            receipt = None
            try:
                try:
                    raw_receipt = control.get_confirmation(operation["id"])
                except Exception:
                    result["pending"].append(operation["id"])
                    continue
                receipt_control = _ReceiptOnly(raw_receipt)
                receipt = self._confirm(operation, 0, receipt_control)
                if not receipt:
                    result["pending"].append(operation["id"])
                    continue
                payload = json.loads(operation["payload"])
                rid, kind = operation["research_id"], operation["kind"]
                if kind == "completion_report":
                    applied = self._materialize_completion_report(operation, payload, receipt_control)
                    result["applied" if applied.get("status") in {"report_pending", "cancelled", "superseded"} else "pending"].append(
                        operation["id"]
                    )
                    continue
                if kind == "boss_effects":
                    try:
                        applied = self.apply_boss_effects(rid, payload["decision_task_id"], control=receipt_control)
                        result["applied" if applied.get("status") == "applied" else "pending"].append(operation["id"])
                    except StoreError as exc:
                        if exc.code != "line_version_conflict":
                            raise
                        with self.connect(True) as c:
                            c.execute(
                                "UPDATE business_operations SET status='recovery_conflict',receipt=?,updated_at=? WHERE id=?",
                                (canonical(receipt), now(), operation["id"]),
                            )
                        result["conflicts"].append(operation["id"])
                    continue
                try:
                    allowed = bool(control.allows_progress(rid, receipt.get("control_generation")))
                except Exception:
                    # The receipt is durable, but an unavailable gate does not prove
                    # the project stopped. Retry before applying any terminal effects.
                    result["pending"].append(operation["id"])
                    continue
                with self.connect(True) as c:
                    current = c.execute("SELECT status FROM business_operations WHERE id=?", (operation["id"],)).fetchone()
                    if not current or current["status"] != "pending_control_confirmation":
                        continue
                    project = self._project(c, rid)
                    try:
                        self.assert_progress(project, receipt.get("control_generation"))
                    except StoreError:
                        allowed = False
                    self._apply_recovered_operation(c, operation, payload, receipt, allowed, result)
            except Exception as exc:
                if is_storage_busy(exc):
                    result["pending"].append(operation["id"])
                    continue
                error_info = {"code": getattr(exc, "code", type(exc).__name__), "message": str(exc)}
                try:
                    with self.connect(True) as c:
                        c.execute(
                            "UPDATE business_operations SET status='recovery_failed',receipt=?,result=?,updated_at=? WHERE id=? AND status='pending_control_confirmation'",
                            (canonical(receipt) if receipt is not None else operation.get("receipt"), canonical({"error": error_info}), now(), operation["id"]),
                        )
                except Exception:
                    pass
                result.setdefault("errors", []).append(operation["id"])
        return result

    def commit_verification(self, cycle_id, submission_version_id, report, execution_generation, control):
        with self.connect(True) as c:
            cycle = self._get(c, "cycle", cycle_id)
            submission = self._get(c, "submission", submission_version_id)
            if not cycle or not submission:
                raise StoreError("verification_input_missing", "验证周期或提交包不存在", 422)
            research_id = cycle["research_id"]
            if submission["research_id"] != research_id or submission.get("cycle_id") != cycle_id:
                raise StoreError("cross_project_reference", "送验包与周期不匹配", 403)
            existing = c.execute(
                "SELECT * FROM business_operations WHERE unique_key=?",
                (f"verify:{cycle_id}:{submission_version_id}",),
            ).fetchone()
            if existing and existing["status"] == "applied":
                return json.loads(existing["result"])
            p = self._project(c, research_id)
            try:
                self.assert_progress(p, execution_generation)
            except StoreError:
                self._put(c, "verification_archive", new_id("late"), {"report": report, "status": "verification_pending"}, research_id)
                return {"route": "halted"}
            version = submission.get("verification_contract_version", 1)
            if version == 2:
                from backend.runtime.evidence import validate_report_facts
                from packages.contracts.research import Verification

                try:
                    Verification.model_validate(report)
                    validate_report_facts(self, research_id, submission, report, cycle.get("line_id"))
                except ValueError as error:
                    raise StoreError("invalid_verification", str(error), 422) from error
            if type(report.get("passed")) is not bool or (version == 1 and not report.get("checks")):
                raise StoreError("invalid_verification", "验证报告需要通过状态与检查依据", 422)
            if cycle.get("status", "active") not in {"active", "verifying"}:
                raise StoreError("cycle_inactive", "当前周期不能接受验证")
            for field in ("spec_id", "spec_version", "code_version", "run_ids"):
                if field in submission and report.get(field) != submission[field]:
                    raise StoreError("verification_binding_mismatch", f"验证输入 {field} 与提交包不匹配", 422)
            count = cycle.get("completed_verify_rounds", 0)
            if count >= cycle["k"]:
                raise StoreError("cycle_waiting_boss", "已到周期汇报轮次，须等待 Boss")
            operation = self._stage(
                c,
                research_id,
                "verification",
                f"verify:{cycle_id}:{submission_version_id}",
                {
                    "cycle_id": cycle_id,
                    "submission_version_id": submission_version_id,
                    "report": report,
                    "base_round": count,
                    "generation": execution_generation,
                },
            )
        receipt = self._confirm(operation, execution_generation, control)
        if not receipt:
            return {"route": "awaiting_confirmation_sync", "operation_id": operation["id"]}
        with self.connect(True) as c:
            op = c.execute("SELECT * FROM business_operations WHERE id=?", (operation["id"],)).fetchone()
            if op["status"] == "applied":
                return json.loads(op["result"])
            cycle = self._get(c, "cycle", cycle_id)
            if cycle.get("completed_verify_rounds", 0) != count:
                raise StoreError("cycle_version_conflict", "验证周期版本已变化")
            round_no = count + 1
            route = "boss" if round_no >= cycle["k"] or report["passed"] else "exploration_and_critic"
            result = {
                "operation_id": operation["id"],
                "route": route,
                "round_no": round_no,
                "reason": "periodic_report" if round_no >= cycle["k"] else "verification_passed" if report["passed"] else "revision_required",
                "passed": report["passed"],
                "cycle_id": cycle_id,
                "submission_version_id": submission_version_id,
            }
            self._put(
                c,
                "cycle",
                cycle_id,
                {**cycle, "completed_verify_rounds": round_no, "status": "waiting_boss" if route == "boss" else "active"},
                research_id,
            )
            report_id = new_id("verification")
            self._put(c, "verification", report_id, {**report, **result, "receipt": receipt}, research_id)
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), operation["id"]),
            )
            self._emit(c, research_id, "verification.completed", result, line_id=cycle.get("line_id"), cycle_id=cycle_id)
            recipients = (
                [{"type": "group", "id": "boss"}]
                if route == "boss"
                else [{"type": "group", "id": f"{cycle['line_id']}/exploration"}, {"type": "group", "id": f"{cycle['line_id']}/critic"}]
            )
            self._put(
                c,
                "outbox",
                operation["id"],
                {"status": "pending", "recipients": recipients, "payload": result, "control_generation": execution_generation},
                research_id,
            )
            return result

    def commit_boss_decision(self, research_id, decision_task_id, decision, control):
        p = self.project(research_id)
        with self.connect(True) as c:
            self.assert_progress(self._project(c, research_id), p["control_generation"])
            op = self._stage(c, research_id, "boss_decision", f"boss:{decision_task_id}", decision)
            if op["status"] == "applied":
                return json.loads(op["result"])
        receipt = self._confirm(op, p["control_generation"], control)
        if not receipt:
            return {"status": "awaiting_confirmation_sync", "id": op["id"]}
        with self.connect(True) as c:
            existing = self._get(c, "boss_decision", decision_task_id)
            if existing:
                return existing
            result = self._put(
                c,
                "boss_decision",
                decision_task_id,
                {**decision, "decision_id": decision_task_id, "receipt": receipt, "status": "applied"},
                research_id,
            )
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), op["id"]),
            )
            self._emit(c, research_id, "boss.decision_created", result)
            return result

    def _prepare_boss_effects_candidate(self, c, research_id, decision_task_id, decision, project, line_id, snapshot):
        self.assert_progress(project)
        assignments = decision.get("assignments", [])
        action = decision["action"]
        if action in {"assign", "continue", "request_evidence", "change_direction"} and project.get("finish_requested"):
            raise StoreError("research_finished", "Boss 已结束研究，不能再次下发新周期")
        if action in {"continue", "request_evidence", "change_direction"} and not assignments and line_id:
            assignments = [{"line_id": line_id, "objective": decision.get("rationale", ""), "priority": 0}]
        targets = []
        seen = set()
        for assignment in assignments if action in {"assign", "continue", "request_evidence", "change_direction"} else []:
            identity = assignment["line_id"]
            current = self._get(c, "line", f"{research_id}:{identity}")
            if not current or identity in seen:
                raise StoreError("invalid_boss_assignment", "Boss 任务包含未知或重复研究线", 422)
            if current.get("finish_requested"):
                raise StoreError("line_finished", "Boss 已结束该方向，不能再次下发新周期")
            seen.add(identity)
            targets.append(
                {
                    **assignment,
                    "original_epoch": current["direction_epoch"],
                    "direction_epoch": current["direction_epoch"] + (1 if action == "change_direction" else 0),
                    "old_cycle_id": current.get("cycle_id"),
                    "k": current["k"],
                }
            )
        ending = []
        if action in {"finish_line", "finish_project"}:
            ending = [
                json.loads(row[0])["line_id"]
                for row in c.execute("SELECT data FROM documents WHERE kind='line' AND research_id=?", (research_id,))
                if action == "finish_project" or json.loads(row[0])["line_id"] == line_id
            ]
            if not ending:
                raise StoreError("invalid_boss_assignment", "结束方向需要有效的研究线", 422)
        return {
            "decision_task_id": decision_task_id,
            "generation": project["control_generation"],
            "targets": targets,
            "ending": ending,
            "action": action,
            "deadline_at": project.get("deadline_at"),
            "report_snapshot": snapshot if snapshot is not None else {"decision": decision},
            "report_if_missing": action == "finish_project",
            "request_report": bool(decision.get("request_report")),
            "created_at": now(),
        }

    def apply_boss_effects(self, research_id, decision_task_id, line_id=None, snapshot=None, control=None):
        """Confirm and materialize one decision's downstream work exactly once.

        The candidate freezes epochs before control confirmation. Its projection,
        line updates, tasks, report snapshot and marker share one short transaction.
        A receipt confirmed before stopping may still be recorded as history, but
        its tasks become cancelled and cannot reopen a stopped project's lines.
        """
        key = f"boss_effects:{decision_task_id}"
        with self.connect(True) as c:
            marker = self._get(c, "boss_effects", decision_task_id)
            if marker:
                if marker["research_id"] != research_id:
                    raise StoreError("cross_project_reference", "Boss 决议不属于当前研究", 403)
                return marker
            decision = self._get(c, "boss_decision", decision_task_id)
            if not decision or decision.get("research_id") != research_id or decision.get("status") != "applied" or not decision.get("receipt"):
                raise StoreError("boss_decision_required", "任务下发需要有效的 Boss 决议", 403)
            previous = c.execute("SELECT * FROM business_operations WHERE unique_key=?", (key,)).fetchone()
            project = self._project(c, research_id)
            if previous:
                operation = dict(previous)
                candidate = json.loads(operation["payload"])
            else:
                candidate = self._prepare_boss_effects_candidate(c, research_id, decision_task_id, decision, project, line_id, snapshot)
                operation = self._stage(c, research_id, "boss_effects", key, candidate)
        if control is None:
            raise StoreError("control_confirmation_required", "新周期与报告任务需要独立控制确认", 503)
        receipt = self._confirm(operation, candidate["generation"], control)
        if not receipt:
            return {"status": "awaiting_confirmation_sync", "operation_id": operation["id"]}
        try:
            dispatch_allowed = bool(control.allows_progress(research_id, candidate["generation"]))
        except Exception:
            # Preserve this confirmed candidate for replay. Cancelling its tasks
            # here would make a transient query failure permanent via the marker.
            return {"status": "awaiting_confirmation_sync", "operation_id": operation["id"]}
        with self.connect(True) as c:
            marker = self._get(c, "boss_effects", decision_task_id)
            if marker:
                return marker
            project = self._project(c, research_id)
            try:
                self.assert_progress(project, candidate["generation"])
            except StoreError:
                dispatch_allowed = False
            created_tasks, cycles = [], []

            def task(task_id, kind, payload):
                existing = self._get(c, "task", task_id)
                if not existing:
                    self._put(
                        c,
                        "task",
                        task_id,
                        {
                            "kind": kind,
                            "payload": payload,
                            "status": "pending" if dispatch_allowed else "cancelled",
                            "created_at": candidate["created_at"],
                            "attempt": 0,
                            "control_generation": candidate["generation"],
                            "boss_decision_id": decision_task_id,
                        },
                        research_id,
                    )
                created_tasks.append(task_id)

            for target in candidate["targets"]:
                identity = target["line_id"]
                cycle_id = f"{decision_task_id}:{identity}:cycle"
                line_key = f"{research_id}:{identity}"
                current = self._get(c, "line", line_key)
                cycle = self._get(c, "cycle", cycle_id)
                if not cycle:
                    if current["direction_epoch"] != target["original_epoch"] or current.get("cycle_id") != target.get("old_cycle_id"):
                        raise StoreError("line_version_conflict", "研究周期或方向代次已变化，不能重放旧 Boss 任务")
                    cycle = self._put(
                        c,
                        "cycle",
                        cycle_id,
                        {
                            "line_id": identity,
                            "direction_epoch": target["direction_epoch"],
                            "k": target["k"],
                            "completed_verify_rounds": 0,
                            "status": "active" if dispatch_allowed else "archived",
                            "objective": target["objective"],
                            "deadline_at": candidate["deadline_at"],
                            "boss_decision_id": decision_task_id,
                        },
                        research_id,
                    )
                    if dispatch_allowed:
                        old_cycle = self._get(c, "cycle", target.get("old_cycle_id")) if target.get("old_cycle_id") else None
                        if old_cycle:
                            self._put(c, "cycle", target["old_cycle_id"], {**old_cycle, "status": "closed", "closed_at": now()}, research_id)
                        self._put(
                            c,
                            "line",
                            line_key,
                            {
                                **current,
                                "direction_epoch": target["direction_epoch"],
                                "cycle_id": cycle_id,
                                "completed_verify_rounds": 0,
                                "phase": "exploration",
                                "objective": target["objective"],
                                "scientific_end_requested": False,
                                "boss_decision_id": decision_task_id,
                            },
                            research_id,
                        )
                        self._emit(
                            c,
                            research_id,
                            "line.phase_changed",
                            {
                                "phase": "exploration",
                                "direction_epoch": target["direction_epoch"],
                                "cycle_id": cycle_id,
                                "completed_verify_rounds": 0,
                            },
                            line_id=identity,
                            cycle_id=cycle_id,
                        )
                task(cycle_id + ":line", "line", {"line_id": identity, "cycle_id": cycle_id, "direction_epoch": cycle["direction_epoch"]})
                cycles.append(cycle_id)
            request_report = candidate["request_report"]
            if not request_report and candidate.get("report_if_missing", False):
                # Check and create in this write transaction so concurrent finish
                # decisions cannot each dispatch a first Paper. Any prior task counts.
                request_report = (
                    c.execute(
                        "SELECT 1 FROM documents WHERE kind='task' AND research_id=? "
                        "AND json_extract(data,'$.kind')='paper' LIMIT 1",
                        (research_id,),
                    ).fetchone()
                    is None
                )
            if request_report:
                from backend.persistence.reporting import report_artifacts

                snapshot_id = decision_task_id + ":report"
                frozen = candidate["report_snapshot"]
                evidence = [frozen["submission"]["id"]] if isinstance(frozen.get("submission"), dict) and frozen["submission"].get("id") else []
                artifacts = report_artifacts(frozen, lambda identity: self._get(c, "artifact", identity), research_id)
                self._put(
                    c,
                    "report_snapshot",
                    snapshot_id,
                    {"snapshot": frozen, "evidence_ids": evidence + [a["artifact_id"] for a in artifacts], "artifacts": artifacts},
                    research_id,
                )
                task(snapshot_id, "paper", {"snapshot_id": snapshot_id})
            self._apply_confirmed_arbitration_finish(
                c, research_id, decision_task_id, candidate, receipt, operation["id"], dispatch_allowed
            )
            if dispatch_allowed:
                for identity in candidate["ending"]:
                    current = self._get(c, "line", f"{research_id}:{identity}")
                    self._put(
                        c,
                        "line",
                        f"{research_id}:{identity}",
                        {
                            **current,
                            "phase": "completed",
                            "finish_requested": True,
                            "scientific_end_requested": True,
                            "boss_decision_id": decision_task_id,
                        },
                        research_id,
                    )
                    self._emit(
                        c,
                        research_id,
                        "line.phase_changed",
                        {
                            "phase": "completed",
                            "direction_epoch": current["direction_epoch"],
                            "cycle_id": current.get("cycle_id"),
                            "finish_requested": True,
                        },
                        line_id=identity,
                        cycle_id=current.get("cycle_id"),
                    )
                    self._cancel_recovery(c, research_id, identity, reason="direction_finished")
                if candidate["action"] == "finish_project":
                    self._update_project(c, research_id, finish_requested=True, scientific_end_requested=True)
                    self._cancel_recovery(c, research_id, reason="research_finished")
            result = self._put(
                c,
                "boss_effects",
                decision_task_id,
                {
                    "status": "applied",
                    "operation_id": operation["id"],
                    "task_ids": created_tasks,
                    "cycle_ids": cycles,
                    "finish_line_ids": candidate["ending"],
                    "dispatch_allowed": dispatch_allowed,
                    "receipt": receipt,
                },
                research_id,
            )
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), operation["id"]),
            )
            self._emit(
                c,
                research_id,
                "boss.tasks_materialized",
                {"decision_id": decision_task_id, "cycle_ids": cycles, "task_ids": created_tasks, "historical": not dispatch_allowed},
            )
            return result
