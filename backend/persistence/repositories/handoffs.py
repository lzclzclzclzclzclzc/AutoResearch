"""Durable verification outbox dispatch, inbox consumption, and agent messaging."""
from __future__ import annotations

import hashlib
import json

from backend.persistence.primitives import StoreError, _DispatchDeferred, canonical, new_id, now


class HandoffRepositoryMixin:
    """Repository methods for verification handoffs, durable inboxes, and agent messages."""

    def _handoff_gate(self, control, research_id, generation):
        try:
            if control.allows_progress(research_id, generation):
                return "allow"
        except Exception:
            return "wait"
        try:
            status = control.status(research_id)
        except Exception:
            return "cancel" if getattr(control, "stopped", False) else "wait"
        if (
            status.get("stopped")
            or status.get("completed")
            or status.get("state") in {"unknown", "quarantined", "completed", "terminated", "terminating"}
            or status.get("control_generation", generation) != generation
        ):
            return "cancel"
        return "allow" if status.get("allowed") else "wait"

    def _verification_handoff(self, c, outbox):
        rid, payload = outbox["research_id"], outbox["payload"]
        project = self._project(c, rid)
        self.assert_progress(project, outbox["control_generation"])
        if project["status"] == "paused":
            raise _DispatchDeferred("wait", "research_paused")
        cycle = self._get(c, "cycle", payload["cycle_id"])
        submission = self._get(c, "submission", payload["submission_version_id"])
        if (
            not cycle
            or not submission
            or cycle.get("research_id") != rid
            or submission.get("research_id") != rid
            or submission.get("cycle_id") != cycle["id"]
            or cycle.get("status") not in {"active", "verifying", "waiting_boss"}
        ):
            raise StoreError("stale_handoff", "交接的研究周期或提交包已失效")
        line = self._get(c, "line", f"{rid}:{cycle['line_id']}")
        if not line or line.get("cycle_id") not in {None, cycle["id"]}:
            raise StoreError("stale_handoff", "交接不属于研究线当前周期")
        operation = c.execute("SELECT * FROM business_operations WHERE id=?", (outbox["id"],)).fetchone()
        if (
            not operation
            or operation["research_id"] != rid
            or operation["kind"] != "verification"
            or operation["status"] != "applied"
            or not operation["receipt"]
            or not operation["result"]
            or json.loads(operation["result"]) != payload
        ):
            raise StoreError("invalid_handoff", "交接需要已生效的验证与控制回执")
        receipt = json.loads(operation["receipt"])
        if (
            not receipt.get("persisted")
            or receipt.get("content_hash") != operation["content_hash"]
            or receipt.get("operation_id") != operation["id"]
            or receipt.get("research_id") != rid
            or receipt.get("control_generation") != outbox["control_generation"]
        ):
            raise StoreError("invalid_handoff", "交接的控制回执无效")
        report_row = c.execute(
            "SELECT data FROM documents WHERE kind='verification' AND research_id=? AND json_extract(data,'$.operation_id')=?",
            (rid, outbox["id"]),
        ).fetchone()
        if not report_row:
            raise StoreError("invalid_handoff", "交接缺少有效验证正文")
        report = json.loads(report_row[0])
        expected = (
            [{"type": "group", "id": "boss"}]
            if payload["route"] == "boss"
            else [{"type": "group", "id": f"{cycle['line_id']}/exploration"}, {"type": "group", "id": f"{cycle['line_id']}/critic"}]
        )
        if sorted(map(canonical, outbox.get("recipients", []))) != sorted(map(canonical, expected)):
            raise StoreError("invalid_handoff_recipients", "验证交接收件人与确定性路由不匹配")
        return cycle, line, report

    def _cancel_outbox(self, outbox_id, reason):
        with self.connect(True) as c:
            outbox = self._get(c, "outbox", outbox_id)
            if outbox and outbox.get("status") == "pending":
                self._put(
                    c,
                    "outbox",
                    outbox_id,
                    {**outbox, "status": "cancelled", "cancel_reason": reason, "cancelled_at": now()},
                    outbox["research_id"],
                )
                self._emit(c, outbox["research_id"], "handoff.cancelled", {"outbox_id": outbox_id, "reason": reason})

    def _defer_outbox(self, outbox_id, reason):
        with self.connect(True) as c:
            outbox = self._get(c, "outbox", outbox_id)
            if outbox and outbox.get("status") == "pending":
                self._put(c, "outbox", outbox_id, {**outbox, "last_dispatch_error": reason}, outbox["research_id"])

    def _deliver_outbox_item(self, candidate, control, scope_guard, result):
        outbox_id, rid = candidate["id"], candidate["research_id"]
        with self.connect(True) as c:
            if scope_guard:
                scope_guard(c)
            current = self._get(c, "outbox", outbox_id)
            if not current or current.get("status") != "pending":
                return
            candidate = self._put(
                c,
                "outbox",
                outbox_id,
                {**current, "dispatch_attempted_at": now(), "dispatch_attempts": current.get("dispatch_attempts", 0) + 1},
                rid,
            )
        with self.connect() as c:
            if scope_guard:
                scope_guard(c)
            cycle, line, report = self._verification_handoff(c, candidate)
        gate = self._handoff_gate(control, rid, candidate["control_generation"])
        if gate != "allow":
            raise _DispatchDeferred(gate, "control_denied" if gate == "cancel" else "control_unavailable")
        line_id, payload = cycle["line_id"], candidate["payload"]
        submission_id = payload["submission_version_id"]
        edge_id = f"{line_id}/verify->boss" if payload["route"] == "boss" else f"{line_id}/verify->{line_id}/exploration"
        message = self.create_message(
            rid,
            cycle["id"] + ":feedback",
            f"{line_id}/verify",
            report.get("content_markdown") or canonical(report),
            message_id="handoff-" + hashlib.sha256(outbox_id.encode()).hexdigest()[:32],
            source_system="verification_dispatch",
            source_event_id=submission_id,
            recipients=candidate["recipients"],
            kind="handoff",
            authored_by_agent_id=f"{line_id}/verify",
            cycle_id=cycle["id"],
            line_id=line_id,
            edge_id=edge_id,
            outbox_id=outbox_id,
            submission_id=submission_id,
            artifact_refs=[],
            structured={"transition": payload, "verification": report},
        )
        gate = self._handoff_gate(control, rid, candidate["control_generation"])
        if gate != "allow":
            raise _DispatchDeferred(gate, "control_denied" if gate == "cancel" else "control_unavailable")
        with self.connect(True) as c:
            if scope_guard:
                scope_guard(c)
            outbox = self._get(c, "outbox", outbox_id)
            if not outbox or outbox.get("status") != "pending":
                result["delivered" if outbox and outbox.get("status") == "delivered" else "cancelled"].append(outbox_id)
                return
            cycle, line, report = self._verification_handoff(c, outbox)
            received_at, inbox_ids = now(), []
            for recipient in outbox["recipients"]:
                identity = hashlib.sha256(canonical([outbox_id, recipient]).encode()).hexdigest()[:32]
                inbox_id, delivery_id = "inbox-" + identity, "delivery-" + identity
                if not self._get(c, "inbox", inbox_id):
                    self._put(
                        c,
                        "inbox",
                        inbox_id,
                        {
                            "inbox_id": inbox_id,
                            "outbox_id": outbox_id,
                            "message_id": message["message_id"],
                            "delivery_id": delivery_id,
                            "recipient": recipient,
                            "recipient_id": recipient["id"],
                            "cycle_id": cycle["id"],
                            "line_id": cycle["line_id"],
                            "direction_epoch": cycle.get("direction_epoch", line["direction_epoch"]),
                            "submission_id": submission_id,
                            "payload": outbox["payload"],
                            "verification": report,
                            "status": "delivered",
                            "received_at": received_at,
                            "control_generation": outbox["control_generation"],
                        },
                        rid,
                    )
                    self._put(
                        c,
                        "message_delivery",
                        delivery_id,
                        {
                            "delivery_id": delivery_id,
                            "message_id": message["message_id"],
                            "inbox_id": inbox_id,
                            "outbox_id": outbox_id,
                            "recipient": recipient,
                            "status": "delivered",
                            "delivered_at": received_at,
                        },
                        rid,
                    )
                    self._emit(
                        c,
                        rid,
                        "message.delivered",
                        {
                            "message_id": message["message_id"],
                            "delivery_id": delivery_id,
                            "inbox_id": inbox_id,
                            "recipient": recipient,
                        },
                        line_id=cycle["line_id"],
                        cycle_id=cycle["id"],
                        conversation_id=message["conversation_id"],
                    )
                    self._emit(
                        c,
                        rid,
                        "handoff.accepted",
                        {
                            "message_id": message["message_id"],
                            "inbox_id": inbox_id,
                            "outbox_id": outbox_id,
                            "recipient": recipient,
                        },
                        line_id=cycle["line_id"],
                        cycle_id=cycle["id"],
                    )
                inbox_ids.append(inbox_id)
            # A local stop synced during inbox preparation rolls this
            # transaction back without holding SQLite locks across Control RPCs.
            project = self._project(c, rid)
            self.assert_progress(project, outbox["control_generation"])
            if project["status"] == "paused":
                raise _DispatchDeferred("wait", "research_paused")
            if outbox["payload"]["route"] == "boss":
                task_id = submission_id + ":boss"
                task = self._get(c, "task", task_id)
                task_payload = {"line_id": cycle["line_id"], "cycle_id": cycle["id"], "submission_id": submission_id}
                if task and (task.get("research_id") != rid or task.get("kind") != "boss" or task.get("payload") != task_payload):
                    raise StoreError("handoff_task_conflict", "Boss 任务身份已经绑定其他提交")
                if not task:
                    self._put(
                        c,
                        "task",
                        task_id,
                        {
                            "kind": "boss",
                            "payload": task_payload,
                            "status": "pending",
                            "created_at": received_at,
                            "attempt": 0,
                            "outbox_id": outbox_id,
                            "control_generation": outbox["control_generation"],
                        },
                        rid,
                    )
                if line.get("cycle_id") == cycle["id"] and not line.get("finish_requested"):
                    self._put(c, "line", f"{rid}:{cycle['line_id']}", {**line, "phase": "waiting_boss"}, rid)
                    self._emit(
                        c,
                        rid,
                        "line.phase_changed",
                        {"phase": "waiting_boss", "cycle_id": cycle["id"]},
                        line_id=cycle["line_id"],
                        cycle_id=cycle["id"],
                    )
            self._put(
                c,
                "outbox",
                outbox_id,
                {
                    **outbox,
                    "status": "delivered",
                    "delivered_at": received_at,
                    "message_id": message["message_id"],
                    "inbox_ids": inbox_ids,
                    "line_id": cycle["line_id"],
                    "cycle_id": cycle["id"],
                    "submission_id": submission_id,
                },
                rid,
            )
        result["delivered"].append(outbox_id)

    def dispatch_outbox(self, control, limit=100, research_id=None, *, only_outbox_id=None, scope_guard=None):
        """At-least-once Verify delivery with idempotent durable recipient inboxes.

        The message is committed first. Its acknowledgement, all inbox receipts,
        and the deterministic Boss task share one transaction. Replaying a crash
        between these commits reuses the message's original source identity.
        """
        limit = max(1, min(int(limit), 1000))
        with self.connect() as c:
            sql = (
                "SELECT data,rowid,ROW_NUMBER() OVER (PARTITION BY research_id ORDER BY "
                "COALESCE(json_extract(data,'$.dispatch_attempted_at'),''),rowid) AS project_rank "
                "FROM documents WHERE kind='outbox' AND json_extract(data,'$.status')='pending'"
            )
            args = []
            if research_id is not None:
                sql += " AND research_id=?"
                args.append(research_id)
            if only_outbox_id is not None:
                sql += " AND id=?"
                args.append(only_outbox_id)
            # Interleave projects and rotate attempts so an unavailable project's
            # old messages cannot monopolize every bounded Worker pass.
            candidates = [
                json.loads(row[0])
                for row in c.execute(
                    "SELECT data FROM (" + sql + ") ORDER BY project_rank,COALESCE(json_extract(data,'$.dispatch_attempted_at'),''),rowid LIMIT ?",
                    [*args, limit],
                )
            ]
        result = {"delivered": [], "cancelled": [], "pending": []}
        for candidate in candidates:
            outbox_id = candidate["id"]
            try:
                self._deliver_outbox_item(candidate, control, scope_guard, result)
            except _DispatchDeferred as exc:
                if exc.state == "cancel":
                    self._cancel_outbox(outbox_id, exc.reason)
                else:
                    self._defer_outbox(outbox_id, exc.reason)
                result["cancelled" if exc.state == "cancel" else "pending"].append(outbox_id)
            except StoreError as exc:
                if exc.code not in {"research_stopped", "deadline_reached", "stale_generation", "stale_handoff", "invalid_handoff", "invalid_handoff_recipients"}:
                    self._defer_outbox(outbox_id, exc.code)
                    result["pending"].append(outbox_id)
                else:
                    self._cancel_outbox(outbox_id, exc.code)
                    result["cancelled"].append(outbox_id)
            except Exception as exc:
                # One malformed destination or failed acknowledgement must not
                # prevent delivery to the other projects in this bounded pass.
                self._defer_outbox(outbox_id, type(exc).__name__)
                result["pending"].append(outbox_id)
        return result

    def consume_inbox(self, research_id, recipient_id, consumer_id, cycle_id=None, control=None):
        """Bind received context to a durable graph consumer, preserving retries."""
        if control is None:
            raise StoreError("control_required", "读取交接上下文需要有效控制门禁", 503)
        project = self.project(research_id)
        self.assert_progress(project)
        if project["status"] == "paused" or self._handoff_gate(control, research_id, project["control_generation"]) != "allow":
            raise StoreError("inbox_control_unavailable", "控制门禁暂不可用，交接上下文尚未读取", 503)
        with self.connect(True) as c:
            current = self._project(c, research_id)
            self.assert_progress(current, project["control_generation"])
            if current["status"] == "paused":
                raise StoreError("inbox_control_unavailable", "控制门禁暂不可用，交接上下文尚未读取", 503)
            sql = "SELECT data FROM documents WHERE kind='inbox' AND research_id=? AND json_extract(data,'$.recipient_id')=?"
            args = [research_id, recipient_id]
            if cycle_id is not None:
                sql += " AND json_extract(data,'$.cycle_id')=?"
                args.append(cycle_id)
            entries = [json.loads(row[0]) for row in c.execute(sql + " ORDER BY rowid", args)]
            accepted = []
            for inbox in entries:
                if inbox.get("control_generation") != project["control_generation"] or inbox.get("status") not in {"delivered", "consumed"}:
                    continue
                if inbox.get("consumed_by") not in {None, consumer_id}:
                    continue
                row = c.execute(
                    "SELECT data,cursor FROM messages WHERE message_id=? AND research_id=?",
                    (inbox["message_id"], research_id),
                ).fetchone()
                if not row:
                    raise StoreError("inbox_message_missing", "交接消息缺失，不能提供不完整上下文", 409)
                if inbox.get("status") != "consumed":
                    inbox = self._put(
                        c,
                        "inbox",
                        inbox["id"],
                        {**inbox, "status": "consumed", "consumed_by": consumer_id, "consumed_at": now()},
                        research_id,
                    )
                    delivery = self._get(c, "message_delivery", inbox["delivery_id"])
                    self._put(
                        c,
                        "message_delivery",
                        inbox["delivery_id"],
                        {**delivery, "status": "acknowledged", "acknowledged_by": consumer_id, "acknowledged_at": inbox["consumed_at"]},
                        research_id,
                    )
                    self._emit(
                        c,
                        research_id,
                        "handoff.consumed",
                        {
                            "inbox_id": inbox["id"],
                            "message_id": inbox["message_id"],
                            "recipient_id": recipient_id,
                            "consumer_id": consumer_id,
                        },
                        line_id=inbox["line_id"],
                        cycle_id=inbox["cycle_id"],
                    )
                accepted.append({**inbox, "message": {**json.loads(row["data"]), "cursor": row["cursor"]}})
            return accepted

    def source_exists(self, research_id, source_id):
        with self.connect() as c:
            return bool(
                c.execute(
                    "SELECT 1 FROM messages WHERE research_id=? AND message_id=? UNION ALL "
                    "SELECT 1 FROM documents WHERE research_id=? AND id=? LIMIT 1",
                    (research_id, source_id, research_id, source_id),
                ).fetchone()
            )

    def deliver_agent_message(self, context, recipient_ids, content, call_id, control, *, existing_message_id=None, wake=True):
        """One local transaction commits the message, each member's inbox and wake-up jobs."""
        rid, generation = context["research_id"], context["control_generation"]
        recipients = sorted(set(recipient_ids))
        fingerprint = hashlib.sha256(canonical([rid, context["agent_id"], recipients, content]).encode()).hexdigest()
        source_id = context["execution_id"] + ":" + call_id
        project = self.project(rid)
        self.assert_progress(project, generation)
        if project["status"] in {"paused", "pausing", "blocked"} or self._handoff_gate(control, rid, generation) != "allow":
            raise StoreError("communication_control_unavailable", "当前门禁不允许投递消息", 503)
        with self.connect(True) as c:
            project = self._project(c, rid)
            self.assert_progress(project, generation)
            if project["status"] in {"paused", "pausing", "blocked"}:
                raise StoreError("communication_control_unavailable", "当前门禁不允许投递消息", 503)
            old = (
                c.execute("SELECT data FROM messages WHERE message_id=? AND research_id=?", (existing_message_id, rid)).fetchone()
                if existing_message_id
                else c.execute("SELECT data FROM messages WHERE source_system='dsh_tool' AND source_event_id=?", (source_id,)).fetchone()
            )
            if old:
                message = json.loads(old[0])
                if message["research_id"] != rid:
                    raise StoreError("cross_project_reference", "消息不属于当前研究", 403)
                if message.get("delivery_hash") and message["delivery_hash"] != fingerprint:
                    raise StoreError("idempotency_conflict", "同一消息调用 ID 不能发送不同内容或收件人")
                if message.get("delivery_hash"):
                    return {"message_id": message["message_id"], "delivery_status": "delivered", "inbox_ids": message["inbox_ids"]}
                if message["content_markdown"] != content or message["sender"]["id"] != context["agent_id"]:
                    raise StoreError("message_delivery_conflict", "只能投递当前成员的真实完整消息")
            elif existing_message_id:
                raise StoreError("inbox_message_missing", "待投递的回复正文不存在", 409)
            topology = self._get(c, "topology", rid)
            nodes = {n["id"]: n for n in topology["nodes"]}
            if any(r not in nodes for r in recipients):
                raise StoreError("unknown_recipient", "消息接收者未登记", 403)
            source_line = context.get("line_id")
            if source_line and context.get("direction_epoch") is not None:
                line = self._get(c, "line", f"{rid}:{source_line}")
                if line["direction_epoch"] != context["direction_epoch"]:
                    raise StoreError("stale_direction", "发送方研究方向代次已失效")
            message_id = message["message_id"] if old else new_id("msg")
            addresses = [{"type": nodes[r]["type"], "id": r} for r in recipients]
            targets = {}
            for recipient in recipients:
                members = (
                    [n["id"] for n in topology["nodes"] if n.get("parentId") == recipient]
                    if nodes[recipient]["type"] == "group"
                    else [recipient]
                )
                if not members:
                    raise StoreError("recipient_absent", "接收组没有可投递的已登记成员")
                targets[recipient] = members
            member_ids = sorted({m for members in targets.values() for m in members})
            inbox_ids = {m: "inbox-" + hashlib.sha256(canonical([message_id, m]).encode()).hexdigest()[:32] for m in member_ids}
            if old:
                message.update(recipients=addresses, delivery_status="delivered", delivery_hash=fingerprint, inbox_ids=list(inbox_ids.values()))
                c.execute("UPDATE messages SET data=? WHERE message_id=?", (canonical(message), message_id))
            else:
                message = self._create_message(
                    c,
                    rid,
                    context["conversation_id"],
                    context["agent_id"],
                    content,
                    message_id=message_id,
                    source_system="dsh_tool",
                    source_event_id=source_id,
                    recipients=addresses,
                    line_id=source_line,
                    direction_epoch=context.get("direction_epoch"),
                    kind="communication",
                    delivery_status="delivered",
                    delivery_hash=fingerprint,
                    inbox_ids=list(inbox_ids.values()),
                    task_id=context["task_id"],
                )
            for member, inbox_id in inbox_ids.items():
                delivery_id = "delivery-" + inbox_id.removeprefix("inbox-")
                node = nodes[member]
                line_id = node["data"].get("line_id")
                line = self._get(c, "line", f"{rid}:{line_id}") if line_id else None
                self._put(
                    c,
                    "inbox",
                    inbox_id,
                    {
                        "inbox_id": inbox_id,
                        "message_id": message_id,
                        "delivery_id": delivery_id,
                        "recipient_id": member,
                        "recipient": {"type": "agent", "id": member},
                        "message_kind": "communication",
                        "cycle_id": None,
                        "line_id": line_id,
                        "direction_epoch": context.get("recipient_direction_epochs", {}).get(member, line["direction_epoch"] if line else None),
                        "control_generation": generation,
                        "status": "delivered",
                        "received_at": now(),
                    },
                    rid,
                )
                self._put(
                    c,
                    "message_delivery",
                    delivery_id,
                    {
                        "delivery_id": delivery_id,
                        "message_id": message_id,
                        "inbox_id": inbox_id,
                        "recipient": {"type": "agent", "id": member},
                        "status": "delivered",
                        "delivered_at": now(),
                    },
                    rid,
                )
                self._emit(
                    c,
                    rid,
                    "message.delivered",
                    {
                        "message_id": message_id,
                        "delivery_id": delivery_id,
                        "inbox_id": inbox_id,
                        "recipient": {"type": "agent", "id": member},
                    },
                    conversation_id=context["conversation_id"],
                )
            for recipient, members in targets.items():
                if not wake:
                    continue  # A reply is delivered as context without an automatic reply-to-reply loop.
                task_id = "communication-" + hashlib.sha256(canonical([message_id, recipient]).encode()).hexdigest()[:32]
                self._put(
                    c,
                    "task",
                    task_id,
                    {
                        "kind": "communication",
                        "status": "pending",
                        "attempt": 0,
                        "created_at": now(),
                        "control_generation": generation,
                        "payload": {"recipient_id": recipient, "message_id": message_id, "inbox_ids": [inbox_ids[m] for m in members]},
                    },
                    rid,
                )
            project = self._project(c, rid)
            self.assert_progress(project, generation)
            if project["status"] in {"paused", "pausing", "blocked"}:
                raise StoreError("communication_control_unavailable", "投递期间门禁已关闭，消息尚未提交", 503)
            return {"message_id": message_id, "delivery_status": "delivered", "inbox_ids": list(inbox_ids.values())}

    def consume_agent_inbox(self, research_id, agent_id, consumer_id, control, direction_epoch=None):
        """Freeze exactly which messages entered a logical model turn, including replay."""
        batch_id = "agent-inbox-" + hashlib.sha256(canonical([research_id, agent_id, consumer_id]).encode()).hexdigest()
        project = self.project(research_id)
        self.assert_progress(project)
        project_generation = project["control_generation"]
        if self._handoff_gate(control, research_id, project_generation) != "allow":
            raise StoreError("inbox_control_unavailable", "无法确认读取收件箱的控制门禁", 503)
        with self.connect(True) as c:
            project = self._project(c, research_id)
            self.assert_progress(project, project_generation)
            old = self._get(c, "agent_inbox_batch", batch_id)
            if old:
                return old["items"]
            rows = c.execute(
                "SELECT data FROM documents WHERE kind='inbox' AND research_id=? "
                "AND json_extract(data,'$.recipient_id')=? AND json_extract(data,'$.message_kind')='communication' "
                "AND json_extract(data,'$.status')='delivered' ORDER BY rowid",
                (research_id, agent_id),
            ).fetchall()
            accepted = []
            for row in rows:
                inbox = json.loads(row[0])
                if inbox["control_generation"] != project["control_generation"]:
                    continue
                if inbox.get("direction_epoch") is not None and inbox["direction_epoch"] != direction_epoch:
                    continue
                message = c.execute(
                    "SELECT data FROM messages WHERE research_id=? AND message_id=?",
                    (research_id, inbox["message_id"]),
                ).fetchone()
                if not message:
                    raise StoreError("inbox_message_missing", "接收消息正文缺失", 409)
                consumed = self._put(
                    c,
                    "inbox",
                    inbox["id"],
                    {**inbox, "status": "consumed", "consumed_by": consumer_id, "consumed_at": now()},
                    research_id,
                )
                delivery = self._get(c, "message_delivery", inbox["delivery_id"])
                self._put(
                    c,
                    "message_delivery",
                    inbox["delivery_id"],
                    {**delivery, "status": "acknowledged", "acknowledged_by": consumer_id, "acknowledged_at": consumed["consumed_at"]},
                    research_id,
                )
                self._emit(
                    c,
                    research_id,
                    "message.acknowledged",
                    {
                        "message_id": inbox["message_id"],
                        "inbox_id": inbox["id"],
                        "recipient_id": agent_id,
                        "consumer_id": consumer_id,
                    },
                    line_id=inbox.get("line_id"),
                )
                accepted.append({**consumed, "message": json.loads(message[0])})
            self._put(c, "agent_inbox_batch", batch_id, {"agent_id": agent_id, "consumer_id": consumer_id, "items": accepted}, research_id)
            return accepted
