"""Shared memory versioning, report publication, and immutable artifact registration."""
from __future__ import annotations

import hashlib
import json
import mimetypes
import os
import shutil
import uuid
from pathlib import Path

from backend.persistence.primitives import StoreError, canonical, new_id, now


class ArtifactsMemoryRepositoryMixin:
    """Repository methods for Boss-owned shared memory, reports, and artifacts."""

    def write_memory(self, research_id, boss_decision_id, update_batch_id, updates, base_memory_version, control, role="boss"):
        if role != "boss":
            raise StoreError("boss_only_memory", "只有 Boss 决议可以维护共享记忆", 403)
        decision = self.get("boss_decision", boss_decision_id)
        if not decision or decision.get("research_id") != research_id or decision.get("status") != "applied" or not decision.get("receipt"):
            raise StoreError("boss_decision_required", "记忆写入需要有效的 Boss 决议", 403)
        with self.connect() as c:
            prior = c.execute(
                "SELECT payload,status,result FROM business_operations WHERE unique_key=?",
                (f"memory:{boss_decision_id}:{update_batch_id}",),
            ).fetchone()
            if prior and prior["status"] == "applied":
                if json.loads(prior["payload"])["updates"] != updates:
                    raise StoreError("idempotency_conflict", "已应用记忆批次的内容不能变化")
                return json.loads(prior["result"])
        p = self.project(research_id)
        payload = {"updates": updates, "base_memory_version": base_memory_version, "boss_decision_id": boss_decision_id}
        with self.connect(True) as c:
            self.assert_progress(self._project(c, research_id), p["control_generation"])
            op = self._stage(c, research_id, "memory", f"memory:{boss_decision_id}:{update_batch_id}", payload)
            if op["status"] == "applied":
                return json.loads(op["result"])
        receipt = self._confirm(op, p["control_generation"], control)
        if not receipt:
            return {"status": "awaiting_confirmation_sync"}
        with self.connect(True) as c:
            op_state = c.execute("SELECT status,result FROM business_operations WHERE id=?", (op["id"],)).fetchone()
            if op_state["status"] == "applied":
                return json.loads(op_state["result"])
            p = self._project(c, research_id)
            if p.get("memory_version", 0) != base_memory_version:
                raise StoreError("memory_version_conflict", "共享记忆已更新，请读取后合并")
            version = base_memory_version + 1
            for update in updates:
                node_id = update.get("node_id") or new_id("memory")
                value = {
                    **update,
                    "node_id": node_id,
                    "memory_version": version,
                    "boss_decision_id": boss_decision_id,
                    "created_at": now(),
                    "receipt": receipt,
                }
                self._put(c, "memory_node", f"{research_id}:{node_id}", value, research_id)
                self._put(c, "memory_version", f"{research_id}:{node_id}:{version}", value, research_id)
            self._update_project(c, research_id, memory_version=version)
            result = {"memory_version": version, "status": "applied"}
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), op["id"]),
            )
            self._emit(c, research_id, "memory.version_created", result)
            return result

    def commit_report(self, research_id, report_id, report, control):
        with self.connect(True) as c:
            existing = self._get(c, "report", report_id)
            if existing:
                if existing.get("research_id") != research_id:
                    raise StoreError("cross_project_reference", "报告不属于当前研究", 403)
                return existing
            project = self._project(c, research_id)
            self.assert_progress(project)
            operation = self._stage(c, research_id, "report", f"report:{report_id}", report)
            generation = project["control_generation"]
        receipt = self._confirm(operation, generation, control)
        if not receipt:
            return {"status": "awaiting_confirmation_sync", "operation_id": operation["id"]}
        with self.connect(True) as c:
            existing = self._get(c, "report", report_id)
            if existing:
                return existing
            result = self._put(c, "report", report_id, {**report, "receipt": receipt, "status": "completed"}, research_id)
            c.execute(
                "UPDATE business_operations SET status='applied',receipt=?,result=?,updated_at=? WHERE id=?",
                (canonical(receipt), canonical(result), now(), operation["id"]),
            )
            self._emit(c, research_id, "report.completed", {"report_id": report_id, "artifact_id": report.get("artifact_id")})
            return result

    def register_artifact(self, research_id, path, media_type="application/octet-stream", **fields):
        file_path = Path(path).resolve()
        if not file_path.is_relative_to(self.data_dir) or not file_path.is_file():
            raise StoreError("unsafe_artifact_path", "产物必须位于研究数据目录内", 422)
        if (
            file_path.is_relative_to(self.data_dir / "credentials")
            or file_path.is_relative_to(self.data_dir / "control")
            or file_path.suffix in {".sqlite", ".dpapi"}
        ):
            raise StoreError("protected_artifact_path", "凭据与运行控制记录不能登记为研究产物", 403)
        requested_id = fields.pop("artifact_id", None)
        with file_path.open("rb") as file:
            sha = hashlib.file_digest(file, "sha256").hexdigest()
        artifact_id = requested_id or "artifact-" + hashlib.sha256(canonical([research_id, sha, file_path.name, media_type, fields]).encode()).hexdigest()[:32]
        existing = self.get("artifact", artifact_id)
        if existing:
            if existing.get("research_id") != research_id or existing["sha256"] != sha:
                raise StoreError("artifact_identity_conflict", "产物身份已经绑定其他文件", 409)
            return existing
        # Mutable implementation workspaces are never the backing store for evidence.
        # Keep the original download name in metadata. Repeating a long run ID
        # below a full content hash can exceed Windows' rename path limit.
        # Existing artifact records continue to resolve their saved paths.
        destination = self.data_dir / "artifacts" / sha[:2] / sha[2:] / ("content" + file_path.suffix)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if not destination.exists():
            temporary = destination.with_name(f".{uuid.uuid4().hex[:8]}.tmp")
            shutil.copyfile(file_path, temporary)
            with temporary.open("rb+") as file:
                os.fsync(file.fileno())
            os.replace(temporary, destination)
        return self.put(
            "artifact",
            artifact_id,
            {
                "artifact_id": artifact_id,
                "relative_path": destination.relative_to(self.data_dir).as_posix(),
                "media_type": media_type or mimetypes.guess_type(file_path.name)[0],
                "size_bytes": destination.stat().st_size,
                "sha256": sha,
                "name": file_path.name,
                "created_at": now(),
                **fields,
            },
            research_id,
        )

    def artifact(self, artifact_id):
        artifact = self.get("artifact", artifact_id)
        if not artifact:
            raise StoreError("artifact_not_found", "产物不存在", 404)
        path = (self.data_dir / artifact["relative_path"]).resolve()
        if not path.is_relative_to(self.data_dir) or not path.is_file():
            raise StoreError("artifact_unavailable", "产物文件不可用", 404)
        return artifact, path
