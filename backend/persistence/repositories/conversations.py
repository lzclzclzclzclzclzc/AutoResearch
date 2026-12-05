"""Conversations, streaming messages, history reconstruction, and tool-call projections."""
from __future__ import annotations

import hashlib
import json

from backend.persistence.event_views import message_search_text, project_tool_calls
from backend.persistence.primitives import StoreError, canonical, new_id, now


class ConversationRepositoryMixin:
    """Repository methods for conversations, messages, streaming deltas, and tool traces."""

    def tool_calls(self, research_id, conversation_id=None, before=None, limit=50, q=None, at_seq=None):
        limit = max(1, min(int(limit), 200))
        with self.connect() as c:
            c.execute("BEGIN")
            # Old runs did not attach conversation IDs to their SDK events.
            conversations = {
                row[0]: row[1]
                for row in c.execute(
                    """SELECT json_extract(data,'$.execution_id'),conversation_id
                FROM messages WHERE research_id=? AND json_extract(data,'$.execution_id') IS NOT NULL""",
                    (research_id,),
                )
            }
            conversations.update(
                {
                    row[0]: row[1]
                    for row in c.execute(
                        """SELECT json_extract(data,'$.execution_attempt_id'),json_extract(data,'$.conversation_id')
                FROM documents WHERE kind='execution' AND research_id=? AND json_extract(data,'$.conversation_id') IS NOT NULL""",
                        (research_id,),
                    )
                }
            )
            rows = c.execute(
                """SELECT data FROM events WHERE research_id=? AND seq<=?
                AND json_extract(data,'$.type') IN ('agent.runtime_event','tool.started','tool.completed','tool.failed')
                AND json_extract(data,'$.payload.notification.payload.event.type') IN ('tool/call','tool/result') ORDER BY seq""",
                (research_id, at_seq if at_seq is not None else 9223372036854775807),
            )
            calls = project_tool_calls((json.loads(row[0]) for row in rows), conversations)
            matches = [
                call
                for call in calls
                if (not conversation_id or call["conversation_id"] == conversation_id)
                and (before is None or call["event_seq"] < int(before))
                and (not q or q.casefold() in canonical([call["tool_name"], call["arguments"], call.get("result")]).casefold())
            ]
            matches.sort(key=lambda call: call["event_seq"], reverse=True)
            return {
                "items": matches[:limit][::-1],
                "next_cursor": str(matches[limit - 1]["event_seq"]) if len(matches) > limit else None,
            }

    def create_conversation(self, research_id, conversation_id, **fields):
        with self.connect(True) as c:
            existing = self._get(c, "conversation", conversation_id)
            if existing:
                if existing["research_id"] != research_id:
                    raise StoreError("cross_project_reference", "会话不属于当前研究", 403)
                participants = {canonical(p): p for p in existing.get("participants", []) + fields.get("participants", [])}
                if len(participants) != len(existing.get("participants", [])):
                    self._emit(
                        c,
                        research_id,
                        "conversation.participants_added",
                        {"participants": fields.get("participants", [])},
                        conversation_id=conversation_id,
                    )
                    return self._put(
                        c,
                        "conversation",
                        conversation_id,
                        {**existing, "participants": list(participants.values())},
                        research_id,
                    )
                return existing
            conversation = {
                "conversation_id": conversation_id,
                "title": fields.pop("title", conversation_id),
                "kind": fields.pop("kind", "discussion"),
                "created_at": now(),
                "unread_position": 0,
                **fields,
            }
            event = self._emit(
                c,
                research_id,
                "conversation.created",
                {"conversation": conversation},
                conversation_id=conversation_id,
            )
            return self._put(
                c,
                "conversation",
                conversation_id,
                {**conversation, "created_event_seq": event["seq"]},
                research_id,
            )

    def _merge_conversation_participants(
        self,
        c,
        research_id,
        conversation_id,
        conversation,
        sender,
        recipients,
        *,
        line_id=None,
        last_message_at=None,
    ):
        participants = {canonical(p): p for p in conversation.get("participants", []) + [sender] + recipients}
        groups = set(conversation.get("group_ids", []))
        for participant in participants.values():
            identity = participant.get("id", "") if isinstance(participant, dict) else participant
            if isinstance(participant, dict) and participant.get("type") == "group":
                groups.add(identity)
            elif "/member-" in identity:
                groups.add(identity.rsplit("/", 1)[0])
        self._put(
            c,
            "conversation",
            conversation_id,
            {
                **conversation,
                "participants": list(participants.values()),
                "group_ids": sorted(groups),
                "line_id": conversation.get("line_id") or line_id,
                "last_message_at": last_message_at,
            },
            research_id,
        )

    def create_message(self, research_id, conversation_id, sender, content_markdown, **fields):
        with self.connect(True) as c:
            return self._create_message(c, research_id, conversation_id, sender, content_markdown, **fields)

    def _create_message(self, c, research_id, conversation_id, sender, content_markdown, **fields):
        conversation = self._get(c, "conversation", conversation_id)
        if conversation and conversation["research_id"] != research_id:
            raise StoreError("cross_project_reference", "会话不属于当前研究", 403)
        if not conversation:
            self._put(
                c,
                "conversation",
                conversation_id,
                {
                    "conversation_id": conversation_id,
                    "title": conversation_id,
                    "kind": "discussion",
                    "created_at": now(),
                    "unread_position": 0,
                },
                research_id,
            )
        source_system = fields.pop("source_system", "business")
        source_id = fields.pop("source_event_id", None) or fields.get("message_id") or new_id("source")
        existing = c.execute(
            "SELECT data,cursor FROM messages WHERE source_system=? AND source_event_id=?",
            (source_system, source_id),
        ).fetchone()
        if existing:
            original = json.loads(existing[0])
            if original["research_id"] != research_id:
                raise StoreError("cross_project_reference", "消息来源 ID 已属于另一研究", 403)
            return {**original, "cursor": existing[1]}
        msg = {
            "message_id": fields.pop("message_id", new_id("msg")),
            "research_id": research_id,
            "conversation_id": conversation_id,
            "sender": sender if isinstance(sender, dict) else {"type": "agent", "id": sender},
            "content_markdown": content_markdown,
            "recipients": [],
            "kind": "discussion",
            "status": "complete",
            "created_at": now(),
            "source_system": source_system,
            "source_event_id": source_id,
            **fields,
        }
        if msg.get("kind") == "discussion_vote":
            msg["search_text"] = message_search_text(msg)
        conversation = self._get(c, "conversation", conversation_id)
        self._merge_conversation_participants(
            c,
            research_id,
            conversation_id,
            conversation,
            msg["sender"],
            msg["recipients"],
            line_id=msg.get("line_id"),
            last_message_at=msg["created_at"],
        )
        cursor = c.execute(
            "INSERT INTO messages(message_id,research_id,conversation_id,source_system,source_event_id,data) VALUES(?,?,?,?,?,?)",
            (msg["message_id"], research_id, conversation_id, source_system, source_id, canonical(msg)),
        ).lastrowid
        event = self._emit(
            c,
            research_id,
            "message.completed" if msg["status"] == "complete" else "message.interrupted",
            {"message_id": msg["message_id"], "message": msg},
            conversation_id=conversation_id,
            agent_id=msg["sender"].get("id"),
            edge_id=msg.get("edge_id"),
            cycle_id=msg.get("cycle_id"),
        )
        msg["event_seq"] = event["seq"]
        c.execute("UPDATE messages SET data=? WHERE message_id=?", (canonical(msg), msg["message_id"]))
        event["payload"]["message"] = msg
        c.execute("UPDATE events SET data=? WHERE research_id=? AND seq=?", (canonical(event), research_id, event["seq"]))
        return {**msg, "cursor": cursor}

    def _stream_conversation(self, c, message):
        conversation_id, research_id = message["conversation_id"], message["research_id"]
        conversation = self._get(c, "conversation", conversation_id)
        if conversation and conversation["research_id"] != research_id:
            raise StoreError("cross_project_reference", "会话不属于当前研究", 403)
        conversation = conversation or {
            "conversation_id": conversation_id,
            "title": conversation_id,
            "kind": "discussion",
            "created_at": message["created_at"],
            "unread_position": 0,
        }
        self._merge_conversation_participants(
            c,
            research_id,
            conversation_id,
            conversation,
            message["sender"],
            message.get("recipients", []),
            line_id=message.get("line_id"),
            last_message_at=message.get("updated_at", message["created_at"]),
        )

    def _stream_event(self, c, event_type, message, payload):
        refs = {
            key: message[key]
            for key in (
                "line_id",
                "group_id",
                "execution_id",
                "task_id",
                "edge_id",
                "cycle_id",
                "graph_node_id",
                "causation_id",
                "correlation_id",
            )
            if message.get(key) is not None
        }
        return self._emit(
            c,
            message["research_id"],
            event_type,
            payload,
            conversation_id=message["conversation_id"],
            agent_id=message["sender"].get("id"),
            **refs,
        )

    def _complete_stream(self, c, row, full_content, status, source_system, source_event_id, fields):
        message = json.loads(row["data"])
        if not message.get("streaming_message"):
            raise StoreError("not_stream_message", "该消息不是流式消息", 409)
        if message["status"] == "interrupted" or (message["status"] == "complete" and status == "interrupted"):
            return {**message, "cursor": row["cursor"]}
        project = self._project(c, message["research_id"])
        try:
            self.assert_progress(project)
        except StoreError:
            if status == "complete":
                if message["status"] == "complete":
                    return {**message, "cursor": row["cursor"]}
                status, full_content = "interrupted", message["content_markdown"]
        if status == "interrupted" and not full_content:
            full_content = message["content_markdown"]
        reserved = {
            "message_id",
            "research_id",
            "conversation_id",
            "sender",
            "created_at",
            "event_seq",
            "started_event_seq",
            "latest_event_seq",
            "streaming_message",
            "stream_source_system",
            "stream_source_event_id",
            "content_markdown",
            "status",
            "cursor",
        }
        if any(key in fields for key in reserved):
            raise StoreError("immutable_message_identity", "流式消息的身份字段不能修改", 422)
        version = int(fields.pop("content_version", message.get("content_version", 1)))
        if version < message.get("content_version", 1):
            raise StoreError("stale_message_version", "不能以旧内容版本覆盖消息", 409)
        if full_content != message["content_markdown"] and version <= message.get("content_version", 1):
            version = message.get("content_version", 1) + 1
        source_id = source_event_id or row["source_event_id"]
        conflict = c.execute(
            "SELECT message_id FROM messages WHERE source_system=? AND source_event_id=? AND message_id<>?",
            (source_system, source_id, message["message_id"]),
        ).fetchone()
        if conflict:
            raise StoreError("message_source_conflict", "消息来源已经绑定其他消息", 409)
        changed = (
            message["status"] != status
            or message["content_markdown"] != full_content
            or any(message.get(key) != value for key, value in fields.items())
            or row["source_system"] != source_system
            or row["source_event_id"] != source_id
        )
        if not changed:
            return {**message, "cursor": row["cursor"]}
        message.update(fields)
        message.update(
            content_markdown=full_content,
            status=status,
            partial=status == "interrupted",
            content_version=version,
            source_system=source_system,
            source_event_id=source_id,
            updated_at=now(),
            completed_at=now(),
        )
        self._stream_conversation(c, message)
        event = self._stream_event(
            c,
            "message.completed" if status == "complete" else "message.interrupted",
            message,
            {
                "message_id": message["message_id"],
                "message": message,
                "full_content": full_content,
                "content_version": version,
                "replace": True,
            },
        )
        message["latest_event_seq"] = event["seq"]
        c.execute(
            "UPDATE messages SET source_system=?,source_event_id=?,data=? WHERE message_id=?",
            (source_system, source_id, canonical(message), message["message_id"]),
        )
        event["payload"]["message"] = message
        c.execute(
            "UPDATE events SET data=? WHERE research_id=? AND seq=?",
            (canonical(event), message["research_id"], event["seq"]),
        )
        return {**message, "cursor": row["cursor"]}

    def upsert_stream_message(
        self,
        research_id,
        message_id,
        conversation_id,
        sender,
        full_content,
        *,
        content_version=1,
        source_event_id,
        **fields,
    ):
        """Persist a cumulative real text snapshot, emitting each delta once.

        Empty first snapshots create no placeholder. A stream keeps one cursor;
        chunk receipts reject duplicate/late append attempts and survive restart.
        """
        if not isinstance(full_content, str) or type(content_version) is not int or content_version < 1:
            raise StoreError("invalid_stream_content", "流式正文与内容版本无效", 422)
        if not source_event_id:
            raise StoreError("message_source_required", "流式消息需要稳定来源 ID", 422)
        chunk_id = str(fields.pop("chunk_id", "") or hashlib.sha256(full_content.encode()).hexdigest())
        source_system = fields.pop("source_system", "dsh")
        sender = sender if isinstance(sender, dict) else {"type": "agent", "id": sender}
        protected = {
            "message_id",
            "research_id",
            "conversation_id",
            "sender",
            "content_markdown",
            "status",
            "created_at",
            "event_seq",
            "latest_event_seq",
            "started_event_seq",
            "streaming_message",
            "stream_source_system",
            "stream_source_event_id",
            "cursor",
        }
        if any(key in fields for key in protected):
            raise StoreError("immutable_message_identity", "流式消息的身份字段不能修改", 422)
        with self.connect(True) as c:
            row = c.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
            message = json.loads(row["data"]) if row else None
            if message and (
                message["research_id"] != research_id
                or message["conversation_id"] != conversation_id
                or message["sender"] != sender
            ):
                raise StoreError("cross_project_reference", "流式消息身份与原记录不匹配", 403)
            if message and not message.get("streaming_message"):
                raise StoreError("not_stream_message", "该消息不是流式消息", 409)
            if message and message.get("stream_source_event_id") != source_event_id:
                raise StoreError("message_source_conflict", "流式消息的来源身份不能变化", 409)
            if message and message["status"] in {"complete", "interrupted"}:
                return {**message, "cursor": row["cursor"]}
            project = self._project(c, research_id)
            try:
                self.assert_progress(project)
            except StoreError:
                return (
                    self._complete_stream(
                        c, row, message["content_markdown"], "interrupted", row["source_system"], None, {}
                    )
                    if row
                    else None
                )
            if not full_content and not message:
                return None
            content_hash = hashlib.sha256(full_content.encode()).hexdigest()
            seen = c.execute(
                "SELECT content_hash FROM message_stream_chunks WHERE message_id=? AND content_version=? AND chunk_id=?",
                (message_id, content_version, chunk_id),
            ).fetchone()
            if seen:
                if seen["content_hash"] != content_hash:
                    raise StoreError("stream_chunk_conflict", "相同流式分片 ID 的内容发生变化", 409)
                return {**message, "cursor": row["cursor"]}
            previous_content = message["content_markdown"] if message else ""
            previous_version = message.get("content_version", 1) if message else content_version
            if message and (
                content_version < previous_version
                or (content_version == previous_version and previous_content.startswith(full_content))
            ):
                c.execute(
                    "INSERT INTO message_stream_chunks VALUES(?,?,?,?,NULL)",
                    (message_id, content_version, chunk_id, content_hash),
                )
                return {**message, "cursor": row["cursor"]}
            replacing = bool(message and content_version > previous_version)
            if message and not replacing and not full_content.startswith(previous_content):
                raise StoreError("stream_content_conflict", "正文修订必须增加内容版本", 409)
            if message is None:
                conflict = c.execute(
                    """SELECT 1 FROM messages WHERE (source_system=? AND source_event_id=?) OR
                    (COALESCE(json_extract(data,'$.stream_source_system'),json_extract(data,'$.source_system'))=? AND
                     json_extract(data,'$.stream_source_event_id')=?)""",
                    (source_system, source_event_id, source_system, source_event_id),
                ).fetchone()
                if conflict:
                    raise StoreError("message_source_conflict", "消息来源已经绑定其他消息", 409)
                message = {
                    "message_id": message_id,
                    "research_id": research_id,
                    "conversation_id": conversation_id,
                    "sender": sender,
                    "content_markdown": full_content,
                    "recipients": [],
                    "kind": "discussion",
                    **fields,
                    "status": "streaming",
                    "partial": True,
                    "created_at": now(),
                    "updated_at": now(),
                    "content_version": content_version,
                    "streaming_message": True,
                    "source_system": source_system,
                    "source_event_id": source_event_id,
                    "stream_source_event_id": source_event_id,
                    "stream_source_system": source_system,
                }
                cursor = c.execute(
                    "INSERT INTO messages(message_id,research_id,conversation_id,source_system,source_event_id,data) VALUES(?,?,?,?,?,?)",
                    (message_id, research_id, conversation_id, source_system, source_event_id, canonical(message)),
                ).lastrowid
                started = self._stream_event(
                    c,
                    "message.started",
                    message,
                    {
                        "message_id": message_id,
                        "content_version": content_version,
                        "sender": sender,
                        "created_at": message["created_at"],
                    },
                )
                message["event_seq"] = message["started_event_seq"] = started["seq"]
                started["payload"]["message"] = {key: value for key, value in message.items() if key != "content_markdown"}
                c.execute(
                    "UPDATE events SET data=? WHERE research_id=? AND seq=?",
                    (canonical(started), research_id, started["seq"]),
                )
            else:
                cursor = row["cursor"]
                message.update(fields)
                message.update(content_markdown=full_content, content_version=content_version, updated_at=now())
            self._stream_conversation(c, message)
            payload = {
                "message_id": message_id,
                "delta": full_content[len(previous_content) :] if not replacing else "",
                "content_version": content_version,
                "chunk_id": chunk_id,
                "replace": replacing,
                "content_length": len(full_content),
            }
            if replacing:
                payload["full_content"] = full_content
            event = self._stream_event(c, "message.delta", message, payload)
            message["latest_event_seq"] = event["seq"]
            c.execute("UPDATE messages SET data=? WHERE message_id=?", (canonical(message), message_id))
            c.execute(
                "INSERT INTO message_stream_chunks VALUES(?,?,?,?,?)",
                (message_id, content_version, chunk_id, content_hash, event["seq"]),
            )
            return {**message, "cursor": cursor}

    def complete_stream_message(
        self, message_id, full_content, status="complete", source_system="dsh", source_event_id=None, **fields
    ):
        if not isinstance(full_content, str) or status not in {"complete", "interrupted"}:
            raise StoreError("invalid_stream_completion", "流式消息完成状态无效", 422)
        with self.connect(True) as c:
            row = c.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
            if row is None:
                return None
            return self._complete_stream(c, row, full_content, status, source_system, source_event_id, fields)

    def _messages_at(self, c, rows, at_seq):
        if not rows:
            return []
        identities = [json.loads(row["data"])["message_id"] for row in rows]
        placeholders = ",".join("?" for _ in identities)
        research_id = json.loads(rows[0]["data"])["research_id"]
        events = c.execute(
            f"""SELECT data FROM events WHERE research_id=?
            AND json_extract(data,'$.payload.message_id') IN ({placeholders}) AND seq<=? ORDER BY seq""",
            [research_id, *identities, at_seq],
        )
        histories = {}
        for row in events:
            event = json.loads(row["data"])
            payload, event_type = event["payload"], event["type"]
            identity = payload["message_id"]
            if event_type == "message.started":
                message = dict(payload.get("message", {}))
                message.setdefault("message_id", identity)
                message.setdefault("research_id", research_id)
                message.setdefault("conversation_id", event.get("conversation_id"))
                message.setdefault("sender", payload.get("sender"))
                message.setdefault("created_at", payload.get("created_at", event["occurred_at"]))
                message.update(
                    content_markdown="",
                    status="streaming",
                    partial=True,
                    content_version=payload.get("content_version", 1),
                    event_seq=event["seq"],
                    latest_event_seq=event["seq"],
                )
                histories[identity] = message
            elif event_type == "message.delta":
                message = histories.get(identity)
                if message is None:
                    continue
                version = payload.get("content_version", message.get("content_version", 1))
                if version < message.get("content_version", 1):
                    continue
                if payload.get("replace"):
                    message["content_markdown"] = payload.get("full_content", "")
                elif version == message.get("content_version", 1):
                    message["content_markdown"] += payload.get("delta", "")
                else:
                    continue
                message.update(content_version=version, latest_event_seq=event["seq"], updated_at=event["occurred_at"])
            elif event_type in {"message.completed", "message.interrupted"}:
                previous = histories.get(identity, {})
                message = {**previous, **payload.get("message", {})}
                message["content_markdown"] = payload.get("full_content", message.get("content_markdown", ""))
                message.update(
                    status="complete" if event_type == "message.completed" else "interrupted",
                    partial=event_type == "message.interrupted",
                    latest_event_seq=event["seq"],
                )
                message.setdefault("event_seq", event["seq"])
                histories[identity] = message
        projected = []
        for row in rows:
            current = json.loads(row["data"])
            message = histories.get(current["message_id"])
            if message is None:
                if current.get("streaming_message"):
                    raise StoreError("message_history_unavailable", "无法还原指定游标的流式消息，请重新获取历史快照", 409)
                message = current
            projected.append({**message, "cursor": row["cursor"], "history_at_seq": at_seq})
        return projected

    def _message_page(self, c, sql, args, limit, q=None, at_seq=None):
        if at_seq is None:
            if q:
                sql += (
                    " AND instr(lower(COALESCE(json_extract(data,'$.search_text'),"
                    "COALESCE(json_extract(data,'$.content_markdown'),'') || ' ' || COALESCE(json_extract(data,'$.vote'),''))),"
                    "lower(?))>0"
                )
                args = [*args, q]
            rows = c.execute(sql + " ORDER BY cursor DESC LIMIT ?", [*args, limit + 1]).fetchall()
            items = [{**json.loads(row["data"]), "cursor": row["cursor"]} for row in rows]
        else:
            sql += " AND CAST(COALESCE(json_extract(data,'$.event_seq'),0) AS INTEGER)<=?"
            args = [*args, at_seq]
            items, scan_before = [], 9223372036854775807
            while len(items) <= limit:
                rows = c.execute(
                    sql + " AND cursor<? ORDER BY cursor DESC LIMIT ?",
                    [*args, scan_before, max(50, limit + 1)],
                ).fetchall()
                if not rows:
                    break
                for message in self._messages_at(c, rows, at_seq):
                    searchable = message_search_text(message)
                    if not q or q.casefold() in searchable.casefold():
                        items.append(message)
                        if len(items) > limit:
                            break
                scan_before = rows[-1]["cursor"]
                if len(rows) < max(50, limit + 1):
                    break
        return {
            "items": items[:limit][::-1],
            "next_cursor": str(items[limit - 1]["cursor"]) if len(items) > limit else None,
        }

    def messages(self, conversation_id, before=None, limit=50, q=None, at_seq=None):
        limit = min(max(int(limit), 1), 200)
        with self.connect() as c:
            sql = "SELECT cursor,data FROM messages WHERE conversation_id=? AND cursor<?"
            args = [conversation_id, int(before) if before else 9223372036854775807]
            return self._message_page(c, sql, args, limit, q=q, at_seq=at_seq)

    def message(self, research_id, message_id):
        with self.connect() as c:
            row = c.execute("SELECT data FROM messages WHERE research_id=? AND message_id=?", (research_id, message_id)).fetchone()
            if not row:
                raise StoreError("message_not_found", "消息不存在", 404)
            return json.loads(row[0])

    def edge_messages(self, research_id, edge_id, before=None, limit=100, q=None, at_seq=None):
        limit = min(max(int(limit), 1), 200)
        with self.connect() as c:
            sql = "SELECT cursor,data FROM messages WHERE research_id=? AND json_extract(data,'$.edge_id')=? AND cursor<?"
            args = [research_id, edge_id, int(before) if before else 9223372036854775807]
            return self._message_page(c, sql, args, limit, q=q, at_seq=at_seq)
