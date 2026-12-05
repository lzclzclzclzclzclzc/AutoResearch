"""Artifact retrieval and ZIP archive export endpoints."""
from __future__ import annotations

import hashlib
import os
import zipfile

from fastapi import APIRouter, Request
from fastapi.responses import FileResponse

from apps.api.deps import _public, get_store, require_request_id
from apps.api.export_views import export_artifacts, export_records
from apps.api.schemas import Export
from backend.persistence import StoreError, canonical, new_id

router = APIRouter()


@router.get("/api/artifacts/{artifact_id}")
def artifact(artifact_id: str, request: Request, download: bool = False):
    info, path = get_store(request).artifact(artifact_id)
    with path.open("rb") as file:
        actual = hashlib.file_digest(file, "sha256").hexdigest()
    if actual != info["sha256"]:
        raise StoreError("artifact_integrity_failed", "产物校验失败，文件可能已改变", 409)
    media_type = (info.get("media_type") or "application/octet-stream").split(";", 1)[0].lower()
    active = media_type in {
        "text/html",
        "application/xhtml+xml",
        "image/svg+xml",
        "application/javascript",
        "text/javascript",
        "application/ecmascript",
        "text/ecmascript",
        "text/xml",
        "application/xml",
    } or path.suffix.lower() in {".html", ".htm", ".xhtml", ".svg", ".js", ".mjs", ".cjs", ".xml"}
    attachment = download or active
    return FileResponse(
        path,
        media_type=media_type,
        filename=info["name"] if attachment else None,
        content_disposition_type="attachment" if attachment else "inline",
        headers={"Content-Security-Policy": "sandbox; default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'"},
    )


@router.post("/api/research/{research_id}/exports")
def export(research_id: str, body: Export, request: Request):
    s = get_store(request)
    root = request.app.state.data_dir
    rid = require_request_id(request, body)

    def work():
        snapshot = s.snapshot(research_id)
        records = _public(export_records(s, research_id, body.kind, snapshot))
        attachments = export_artifacts(s, research_id, body.kind, records)
        directory = root / "artifacts" / research_id
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"export-{new_id()}.zip"
        temporary = target.with_suffix(".tmp")
        try:
            with zipfile.ZipFile(temporary, "w", zipfile.ZIP_DEFLATED) as archive:
                for name, value in records.items():
                    archive.writestr(name, canonical(value))
                for info in attachments:
                    _, source = s.artifact(info["artifact_id"])
                    archive.write(source, f"artifacts/{info['artifact_id']}/{source.name}")
            os.replace(temporary, target)
            registered = s.register_artifact(research_id, target, "application/zip", purpose="export")
        except BaseException:
            temporary.unlink(missing_ok=True)
            target.unlink(missing_ok=True)
            raise
        return {
            "artifact_id": registered["artifact_id"],
            "download_url": f"/api/artifacts/{registered['artifact_id']}?download=true",
            "kind": body.kind,
            "research_id": research_id,
            "version": 1,
        }

    return s.idempotent_io(
        "export",
        rid,
        {"research_id": research_id, "kind": body.kind},
        work,
        legacy_kind="export",
        legacy_match=lambda doc: doc.get("research_id") == research_id and doc.get("kind", "all") == body.kind,
        conflict_message="请求 ID 已用于其他研究或导出类型",
    )
