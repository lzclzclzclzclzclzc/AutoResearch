import hashlib
import json
import zipfile
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from apps.api.main import create_app
from backend.persistence import StoreError
from backend.persistence.store import Store, now
from backend.services.credentials import CredentialService


SECRET = "sk-SYNTHETIC-GOVERNANCE-SECRET-987654"
CAP_TOKEN = "cap-SYNTHETIC-GATEWAY-TOKEN-123456"
CRED_REF = "credential-0123456789abcdef0123456789abcdef"


class _GovernanceControl:
    def __init__(self, projects=None):
        self.projects = projects or {
            "secret-proj-1": {"research_id": "secret-proj-1", "state": "running", "stopped": False}
        }

    def status(self, research_id=None):
        if research_id is None:
            return {"control_epoch": "gov-epoch", "journal_unknown": False, "projects": self.projects}
        return self.projects.get(
            research_id,
            {
                "research_id": research_id,
                "control_epoch": "gov-epoch",
                "state": "unknown",
                "stopped": True,
                "secret": SECRET,
                "gateway_token": CAP_TOKEN,
            },
        )

    def allows_progress(self, *args):
        return True


def _client(tmp_path, control=None):
    app = create_app(tmp_path, control_client=control or _GovernanceControl(), testing=True)
    client = TestClient(app)
    csrf = client.get("/api/session").json()["csrf_token"]
    client.headers.update({"X-CSRF-Token": csrf})
    return client, app


def _assert_no_secrets(payload, forbidden=(SECRET, CAP_TOKEN, CRED_REF)):
    text = json.dumps(payload, ensure_ascii=False)
    for token in forbidden:
        assert token not in text, f"Unexpected secret leak: {token}"


def test_all_read_endpoints_redact_sensitive_fields(tmp_path):
    c, app = _client(tmp_path)
    created = c.post(
        "/api/research",
        json={
            "title": "Governance read test",
            "topic": f"Inspect api_key={SECRET}",
            "description": f"Authorization: Bearer {SECRET}",
            "mode": "demo",
            "client_request_id": "gov-proj-1",
        },
    )
    assert created.status_code == 201, created.text
    rid = created.json()["id"]
    s = app.state.store

    # Seed persisted records containing sensitive keys and inline credential strings.
    s.put(
        "spec",
        "spec-gov-1",
        {"question": f"api_key={SECRET}", "capability": CAP_TOKEN, "gateway_token": CAP_TOKEN},
        rid,
    )
    s.put(
        "submission",
        "sub-gov-1",
        {
            "spec_id": "spec-gov-1",
            "notes": f"authorization=Bearer {SECRET}",
            "secret": SECRET,
            "credential_ref": CRED_REF,
        },
        rid,
    )
    s.put(
        "verification",
        "ver-gov-1",
        {
            "submission_version_id": "sub-gov-1",
            "passed": False,
            "content_markdown": f"api_key={SECRET}",
            "gateway_capability": CAP_TOKEN,
        },
        rid,
    )
    s.put(
        "memory_node",
        "mem-gov-1",
        {"content": f"api_key={SECRET}", "credential_ref": CRED_REF, "gateway_token": CAP_TOKEN},
        rid,
    )
    s.put(
        "memory_version",
        "mem-gov-1:1",
        {"content": f"api_key={SECRET}", "secret": SECRET},
        rid,
    )
    s.put(
        "execution",
        "exec-gov-1",
        {"agent_id": "boss/member-01", "status": "completed", "gateway_token": CAP_TOKEN, "api_key": SECRET},
        rid,
    )
    cid = f"{rid}/chat"
    edge = "line-01/exploration->line-01/critic"
    s.create_conversation(rid, cid, title=f"Chat api_key={SECRET}")
    msg = s.create_message(
        rid,
        cid,
        "boss/member-01",
        f"Hello api_key={SECRET}",
        edge_id=edge,
        capability=CAP_TOKEN,
        gateway_token=CAP_TOKEN,
        credential_ref=CRED_REF,
    )
    tool_evt = {
        "type": "notification",
        "method": "session.event",
        "payload": {
            "event": {
                "type": "tool/result",
                "data": {
                    "message": {
                        "toolCallId": "tc-gov-1",
                        "content": [{"type": "text", "text": f"authorization=Bearer {SECRET}"}],
                    }
                },
            }
        },
    }
    s.emit(
        rid,
        "tool.completed",
        {"notification": tool_evt, "secret": SECRET, "gateway_token": CAP_TOKEN},
        conversation_id=cid,
    )
    s.put(
        "command",
        "cmd-gov-1",
        {"research_id": rid, "kind": "pause", "status": "applied", "secret": SECRET, "gateway_token": CAP_TOKEN},
        rid,
    )
    s.patch("provider", "deepseek-default", credential_ref=CRED_REF, gateway_token=CAP_TOKEN)

    endpoints = [
        "/api/research",
        f"/api/research/{rid}/configuration",
        f"/api/research/{rid}/snapshot",
        f"/api/research/{rid}/submissions/sub-gov-1",
        f"/api/research/{rid}/memory",
        f"/api/research/{rid}/control-status",
        "/api/commands/cmd-gov-1",
        f"/api/research/{rid}/timeline",
        f"/api/research/{rid}/tool-calls",
        f"/api/research/{rid}/conversations",
        f"/api/conversations/{cid}/messages",
        f"/api/research/{rid}/messages/{msg['message_id']}",
        f"/api/research/{rid}/agents/boss/executions",
        f"/api/research/{rid}/edges/{edge}/messages",
        "/api/settings/providers",
        "/api/settings/team",
    ]
    for path in endpoints:
        resp = c.get(path)
        assert resp.status_code == 200, f"{path} failed: {resp.status_code} {resp.text}"
        _assert_no_secrets(resp.json())


def test_health_minimizes_sensitive_internals(tmp_path, monkeypatch):
    app = create_app(tmp_path, control_client=_GovernanceControl(), testing=True)
    app.state.store = Store(tmp_path)
    app.state.store.put(
        "system",
        "worker",
        {
            "status": "running",
            "pid": 998877,
            "owner": "sensitive-local-user",
            "heartbeat_at": now(),
            "active_tasks": 1,
            "dsh": {
                "available": True,
                "sdk_version": "0.2.1rc2",
                "runtime_version": "0.2.1rc2",
                "runtime_source": "bundled_native",
                "dsh_bin": "C:\\Users\\sensitive-local-user\\secret\\dsh.exe",
                "profile": "sdk",
            },
        },
    )
    monkeypatch.setattr(
        "backend.adapters.dsh.runtime_availability",
        lambda: {"available": True, "dsh_bin": "C:\\Users\\sensitive-local-user\\secret\\dsh.exe"},
    )

    # Unauthenticated request (no /api/session cookie)
    unauth_client = TestClient(app)
    resp = unauth_client.get("/api/health")
    assert resp.status_code == 200
    body = resp.json()

    assert body["status"] == "ok"
    assert body["database"] == "available"
    assert body["version"] == "0.1.0"
    assert body["control"]["available"] is True
    assert body["control"]["project_count"] == 1
    assert "projects" not in body["control"]
    assert "secret-proj-1" not in json.dumps(body)

    assert body["worker"]["available"] is True
    assert "pid" not in body["worker"]
    assert "owner" not in body["worker"]
    assert "dsh" not in body["worker"]
    assert "998877" not in json.dumps(body)
    assert "sensitive-local-user" not in json.dumps(body)

    assert body["runtime"]["available"] is True
    assert "dsh_bin" not in body["runtime"]


@pytest.mark.asyncio
async def test_sse_events_survive_transient_storage_busy(tmp_path, monkeypatch):
    from apps.api.routers import conversations

    app = create_app(tmp_path, control_client=_GovernanceControl(), testing=True)
    store = Store(tmp_path)
    app.state.store = store
    project = store.create_project({"title": "SSE busy", "topic": "Resilience", "client_request_id": "sse-busy-1"})
    rid = project["id"]
    store.emit(rid, "research.note", {"message": f"api_key={SECRET}", "secret": SECRET})

    original_events = store.events
    calls = {"count": 0}
    sleep_calls = []

    def flaky_events(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] == 1:
            raise StoreError("storage_busy", "研究记录正在写入，稍后自动重试", 503)
        return original_events(*args, **kwargs)

    async def fake_sleep(delay):
        sleep_calls.append(delay)

    store.events = flaky_events
    monkeypatch.setattr(conversations.asyncio, "sleep", fake_sleep)

    disconnected = False

    async def is_disconnected():
        return disconnected

    fake_request = SimpleNamespace(app=app, headers={}, is_disconnected=is_disconnected)
    response = await conversations.stream_events(rid, fake_request, after=0)

    chunks = []
    async for chunk in response.body_iterator:
        text = chunk.decode() if isinstance(chunk, bytes) else chunk
        chunks.append(text)
        if "event: research.note" in text:
            disconnected = True

    payload = "".join(chunks)
    assert calls["count"] >= 2
    assert 0.5 in sleep_calls
    assert "storage.unavailable" not in payload
    assert "event: research.note" in payload
    assert SECRET not in payload
    app.state.control_executor.shutdown(wait=True)


def test_export_leaves_only_one_zip_file_and_preserves_integrity(tmp_path):
    c, app = _client(tmp_path)
    rid = c.post(
        "/api/research",
        json={"title": "Export cleanup", "topic": "No 2x ZIP leak", "client_request_id": "export-clean-proj"},
    ).json()["id"]

    exported = c.post(f"/api/research/{rid}/exports", json={"client_request_id": "export-clean-1"})
    assert exported.status_code == 200, exported.text
    artifact_id = exported.json()["artifact_id"]

    artifacts_dir = tmp_path / "artifacts"
    zip_files = list(artifacts_dir.rglob("*.zip"))
    tmp_files = list(artifacts_dir.rglob("*.tmp"))
    staging_dirs = [p for p in artifacts_dir.iterdir() if p.is_dir() and p.name.startswith(".export-")]

    assert len(zip_files) == 1
    assert not tmp_files
    assert not staging_dirs
    assert not list((artifacts_dir / rid).glob("export-*.zip")) if (artifacts_dir / rid).exists() else True

    info, canonical_path = app.state.store.artifact(artifact_id)
    assert zip_files[0].resolve() == canonical_path.resolve()

    download = c.get(exported.json()["download_url"])
    assert download.status_code == 200
    assert hashlib.sha256(download.content).hexdigest() == info["sha256"]
    with zipfile.ZipFile(canonical_path) as archive:
        assert "snapshot.json" in archive.namelist()


def test_concurrent_store_init_does_not_race_or_overwrite_config(tmp_path):
    # Cold start: 12 concurrent Store(tmp_path) initializations must all succeed cleanly.
    with ThreadPoolExecutor(max_workers=12) as pool:
        stores = list(pool.map(lambda _: Store(tmp_path), range(12)))

    team = stores[0].get("settings", "team")
    provider = stores[0].get("provider", "deepseek-default")
    assert team["version"] == 1
    assert provider["version"] == 1

    # Save customized team/provider settings, then re-run concurrent Store(tmp_path) inits.
    stores[0].patch("settings", "team", n=5)
    stores[0].patch("provider", "deepseek-default", display_name="Custom DeepSeek", base_url="https://proxy.example/anthropic")

    with ThreadPoolExecutor(max_workers=8) as pool:
        reloaded = list(pool.map(lambda _: Store(tmp_path), range(8)))

    assert reloaded[-1].get("settings", "team")["n"] == 5
    assert reloaded[-1].get("provider", "deepseek-default")["display_name"] == "Custom DeepSeek"
    assert reloaded[-1].get("provider", "deepseek-default")["base_url"] == "https://proxy.example/anthropic"


def test_get_secret_fails_closed_when_configured_dpapi_file_missing(tmp_path, monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-SYNTHETIC-ENV-FALLBACK-123456")
    store = Store(tmp_path)
    service = CredentialService(tmp_path, store)

    # Unconfigured default provider may fall back to DEEPSEEK_API_KEY.
    assert service.get_secret("deepseek-default") == "sk-SYNTHETIC-ENV-FALLBACK-123456"

    # Once a stored credential_ref is configured, missing .dpapi file MUST fail closed (None).
    store.patch(
        "provider",
        "deepseek-default",
        configured=True,
        credential_ref=CRED_REF,
        credential_version=1,
        credential_disabled=False,
    )
    assert not (tmp_path / "credentials" / f"{CRED_REF}.dpapi").exists()
    assert service.get_secret("deepseek-default") is None

    # Configured=True even without credential_ref also fails closed.
    store.patch("provider", "deepseek-default", configured=True, credential_ref=None)
    assert service.get_secret("deepseek-default") is None
