from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
import zipfile
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from apps.api.main import create_app
from backend.persistence import Store, StoreError
from backend.persistence.idempotency import run_idempotent_async
from backend.services.credentials import CredentialService


class FakeControl:
    def __init__(self, allowed=True):
        self.allowed = allowed
        self.projects = {}

    def status(self, research_id=None):
        if not research_id:
            return {"control_epoch": "unit-test", "projects": self.projects}
        return self.projects.get(research_id, {"state": "unknown", "stopped": not self.allowed})

    def terminate(self, research_id, reason="user_requested", stop_id=None):
        return self.projects.setdefault(
            research_id,
            {
                "research_id": research_id,
                "stop_id": stop_id,
                "reason": reason,
                "state": "stopped_pending_sync",
                "stopped": True,
                "unfinished": [],
                "stop_journal_persisted": True,
                "db_synced": False,
            },
        )

    def allows_progress(self, *args):
        return self.allowed

    def register_project(self, research_id, deadline_at=None, control_generation=1):
        self.projects[research_id] = {
            "research_id": research_id,
            "state": "running",
            "allowed": self.allowed,
            "stopped": False,
            "deadline_at": deadline_at,
            "control_generation": control_generation,
        }


def _make_app(tmp_path, control=None):
    app = create_app(tmp_path, control_client=control or FakeControl(), testing=True)
    app.state.store = Store(tmp_path)
    client = TestClient(app)
    csrf = client.get("/api/session").json()["csrf_token"]
    client.headers.update({"X-CSRF-Token": csrf})
    return app, client, csrf


def _thread_client(app, cookies, csrf) -> TestClient:
    tc = TestClient(app)
    tc.cookies.update(cookies)
    tc.headers.update({"X-CSRF-Token": csrf})
    return tc


def _idempotency_rows(store: Store, scope: str | None = None):
    with store.connect() as c:
        if scope is None:
            rows = c.execute("SELECT scope, request_id, request_hash, result FROM idempotency").fetchall()
        else:
            rows = c.execute(
                "SELECT scope, request_id, request_hash, result FROM idempotency WHERE scope=?",
                (scope,),
            ).fetchall()
        return [dict(r) for r in rows]


def _ad_hoc_doc_count(store: Store) -> int:
    with store.connect() as c:
        return c.execute(
            "SELECT COUNT(*) FROM documents WHERE kind IN ('credential_delete', 'provider_test', 'command', 'export')"
        ).fetchone()[0]


@pytest.fixture
def messages_server():
    routes = {}
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length) or b"{}")
            received.append({"path": self.path, "headers": dict(self.headers), "body": body})
            handler = routes.get(self.path)
            status, data = handler() if callable(handler) else (handler or (404, {"error": "not found"}))
            raw = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    skipped = []
    try:
        while True:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            if server.server_port not in {8766, 8767}:
                break
            skipped.append(server)
    finally:
        for s in skipped:
            s.server_close()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", routes, received
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_migrated_endpoints_replay_and_conflict_using_idempotency_table_without_ad_hoc_docs(
    tmp_path, monkeypatch, messages_server
):
    base, routes, received = messages_server
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    synthetic = "sk-IDEMPOTENCY-SECRET-CHECK-987654321"
    routes["/anthropic/v1/messages"] = (
        200,
        {
            "id": "msg-idem",
            "type": "message",
            "role": "assistant",
            "model": f"deepseek-flash-{synthetic}",
            "content": [{"type": "text", "text": f"OK {synthetic}"}],
            "stop_reason": "end_turn",
        },
    )

    # Mock DPAPI prepare/get_secret so test stays portable and deterministic across hosts,
    # while still verifying CredentialService lifecycle and zero secret leakage.
    monkeypatch.setattr(
        CredentialService,
        "prepare",
        lambda self, secret: {
            "credential_ref": "credential-0123456789abcdef0123456789abcdef",
            "credential_mask": f"••••{secret[-4:]}",
            "configured": True,
            "credential_updated_at": "2026-12-05T00:00:00Z",
            "credential_disabled": False,
        },
    )
    monkeypatch.setattr(
        CredentialService,
        "get_secret",
        lambda self, provider_id="deepseek-default", version=None: (
            synthetic if (self.store.get("provider", provider_id) or {}).get("configured") else None
        ),
    )

    app, c, _ = _make_app(tmp_path)
    store = app.state.store

    # 1. save_team: replay + conflict (different n, different version)
    team = c.get("/api/settings/team").json()
    team_req = {**team, "n": 3, "client_request_id": "team-save-1"}
    r1 = c.put("/api/settings/team", json=team_req)
    assert r1.status_code == 200, r1.text
    r2 = c.put("/api/settings/team", json=team_req)
    assert r2.status_code == 200 and r2.json() == r1.json()
    assert c.put("/api/settings/team", json={**team, "n": 4, "client_request_id": "team-save-1"}).status_code == 409
    assert c.put("/api/settings/team", json={**team_req, "version": team["version"] + 1}).status_code == 409

    # 2. save_provider: replay + conflict (url/key/version) + secondary provider
    prov_current = c.get("/api/settings/providers").json()["items"][0]
    prov_req = {
        "version": prov_current["version"],
        "base_url": base + "/anthropic",
        "api_key": synthetic,
        "client_request_id": "prov-save-1",
    }
    p1 = c.put("/api/settings/providers/deepseek-default", json=prov_req)
    assert p1.status_code == 200, p1.text
    p2 = c.put("/api/settings/providers/deepseek-default", json=prov_req)
    assert p2.status_code == 200 and p2.json() == p1.json()
    p_conflict = c.put(
        "/api/settings/providers/deepseek-default",
        json={**prov_req, "api_key": "sk-DIFFERENT-KEY-00000000"},
    )
    assert p_conflict.status_code == 409 and p_conflict.json()["code"] == "idempotency_conflict"
    assert c.put("/api/settings/providers/other-provider", json={
        "base_url": "https://other.example/anthropic",
        "client_request_id": "prov-other-1",
    }).status_code == 200

    # 3. provider_test: replay + conflict (other provider_id)
    t1 = c.post("/api/settings/providers/deepseek-default/test", json={"client_request_id": "test-prov-1"})
    assert t1.status_code == 200, t1.text
    assert t1.json()["model_available"] is True
    assert len(received) == 1
    t2 = c.post("/api/settings/providers/deepseek-default/test", json={"client_request_id": "test-prov-1"})
    assert t2.status_code == 200 and t2.json() == t1.json()
    assert len(received) == 1
    t_conflict = c.post("/api/settings/providers/other-provider/test", json={"client_request_id": "test-prov-1"})
    assert t_conflict.status_code == 409 and t_conflict.json()["code"] == "idempotency_conflict"

    # 4. create_research, command, command_status, export, delete/restore
    created = c.post(
        "/api/research",
        json={"title": "Idem task", "topic": "Unified idempotency", "mode": "demo", "client_request_id": "res-1"},
    )
    assert created.status_code == 201
    rid = created.json()["id"]
    assert c.post(
        "/api/research",
        json={"title": "Idem task", "topic": "Unified idempotency", "mode": "demo", "client_request_id": "res-1"},
    ).json()["id"] == rid
    assert c.post(
        "/api/research",
        json={"title": "Idem task", "topic": "Changed topic", "mode": "demo", "client_request_id": "res-1"},
    ).status_code == 409

    created_other = c.post(
        "/api/research",
        json={"title": "Other task", "topic": "Other", "mode": "demo", "client_request_id": "res-2"},
    )
    other_rid = created_other.json()["id"]

    # Command: pause replay + conflicts (different kind / research_id / provider_config_id) + GET /api/commands/{id}
    cmd1 = c.post(f"/api/research/{rid}/commands", json={"kind": "pause", "client_request_id": "cmd-1"})
    assert cmd1.status_code == 202
    assert c.post(f"/api/research/{rid}/commands", json={"kind": "pause", "client_request_id": "cmd-1"}).json() == cmd1.json()
    assert c.get("/api/commands/cmd-1").json() == cmd1.json()
    assert c.post(f"/api/research/{rid}/commands", json={"kind": "resume", "client_request_id": "cmd-1"}).status_code == 409
    assert c.post(f"/api/research/{other_rid}/commands", json={"kind": "pause", "client_request_id": "cmd-1"}).status_code == 409

    rebind1 = c.post(
        f"/api/research/{rid}/commands",
        json={"kind": "rebind_credential", "provider_config_id": "deepseek-default", "client_request_id": "cmd-rebind-1"},
    )
    assert rebind1.status_code == 202
    assert (
        c.post(
            f"/api/research/{rid}/commands",
            json={"kind": "rebind_credential", "provider_config_id": "other-provider", "client_request_id": "cmd-rebind-1"},
        ).status_code
        == 409
    )

    # Export: replay + conflicts (different kind / research_id)
    exp1 = c.post(f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "exp-1"})
    assert exp1.status_code == 200
    assert c.post(f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "exp-1"}).json() == exp1.json()
    assert c.post(f"/api/research/{rid}/exports", json={"kind": "report", "client_request_id": "exp-1"}).status_code == 409
    assert c.post(f"/api/research/{other_rid}/exports", json={"kind": "all", "client_request_id": "exp-1"}).status_code == 409
    assert len(store.list("artifact", rid)) == 1

    # credential_delete: replay + conflict (different provider_id) + verify no duplicate events
    del1 = c.delete("/api/settings/providers/deepseek-default/credential?client_request_id=cred-del-1")
    assert del1.status_code == 200
    assert del1.json()["credential_disabled"] is True
    version_after_del = del1.json()["credential_version"]
    blocked_events_before = [e for e in store.events(rid) if e["type"] == "research.blocked"]
    del2 = c.delete("/api/settings/providers/deepseek-default/credential", headers={"Idempotency-Key": "cred-del-1"})
    assert del2.status_code == 200 and del2.json() == del1.json()
    assert store.get("provider", "deepseek-default")["credential_version"] == version_after_del
    assert len([e for e in store.events(rid) if e["type"] == "research.blocked"]) == len(blocked_events_before)
    del_conflict = c.delete("/api/settings/providers/other-provider/credential?client_request_id=cred-del-1")
    assert del_conflict.status_code == 409 and del_conflict.json()["code"] == "idempotency_conflict"

    # delete_research + restore_research: replay + conflict
    store.update_project(rid, status="terminated")
    dr1 = c.delete(f"/api/research/{rid}", headers={"Idempotency-Key": "vis-1"})
    assert dr1.status_code == 200 and dr1.json()["deleted"] is True
    assert c.delete(f"/api/research/{rid}?client_request_id=vis-1").json() == dr1.json()
    assert c.post(f"/api/research/{rid}/restore", json={"client_request_id": "vis-1"}).status_code == 409
    rr1 = c.post(f"/api/research/{rid}/restore", json={"client_request_id": "vis-2"})
    assert rr1.status_code == 200 and rr1.json()["deleted"] is False
    assert c.post(f"/api/research/{rid}/restore", json={"client_request_id": "vis-2"}).json() == rr1.json()

    # Assert NO ad-hoc documents cache rows exist
    assert _ad_hoc_doc_count(store) == 0

    # Assert results are stored in `idempotency` table under expected scopes
    scopes = {row["scope"] for row in _idempotency_rows(store)}
    assert {
        "team",
        "provider:deepseek-default",
        "provider:other-provider",
        "provider_test",
        "command",
        "export",
        "credential_delete",
        f"research_visibility:{rid}",
    }.issubset(scopes)

    # Assert ZERO secret or credential_ref leakage anywhere in `idempotency` table or SQLite file bytes
    for row in _idempotency_rows(store):
        for col in row.values():
            assert synthetic not in str(col)
            assert "credential-0123456789abcdef0123456789abcdef" not in str(col)
    for db_file in tmp_path.glob("business.sqlite*"):
        assert synthetic.encode() not in db_file.read_bytes()


def test_concurrent_duplicate_requests_never_execute_side_effects_twice(tmp_path, monkeypatch):
    app, main_client, csrf = _make_app(tmp_path)
    store = app.state.store
    cookies = dict(main_client.cookies)
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)

    # 1. Concurrent provider_test
    entered_http = threading.Event()
    release_http = threading.Event()
    http_calls = []

    class SlowHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            http_calls.append(self.path)
            entered_http.set()
            assert release_http.wait(timeout=5)
            raw = json.dumps({
                "id": "msg-slow",
                "type": "message",
                "role": "assistant",
                "model": "deepseek-flash",
                "content": [{"type": "text", "text": "OK"}],
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHandler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        ver = main_client.get("/api/settings/providers").json()["items"][0]["version"]
        assert main_client.put(
            "/api/settings/providers/deepseek-default",
            json={"version": ver, "base_url": f"http://127.0.0.1:{server.server_port}/anthropic", "client_request_id": "conc-save"},
        ).status_code == 200
        monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-CONCURRENT-TEST-KEY-1234")

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(
                lambda: _thread_client(app, cookies, csrf).post(
                    "/api/settings/providers/deepseek-default/test",
                    json={"client_request_id": "conc-test-1"},
                )
            )
            assert entered_http.wait(timeout=5)
            f2 = pool.submit(
                lambda: _thread_client(app, cookies, csrf).post(
                    "/api/settings/providers/deepseek-default/test",
                    json={"client_request_id": "conc-test-1"},
                )
            )
            r2 = f2.result(timeout=5)
            assert r2.status_code == 409 and r2.json()["code"] == "idempotency_in_progress"
            # Different provider with same ID while in-flight -> idempotency_conflict
            r_conflict = _thread_client(app, cookies, csrf).post(
                "/api/settings/providers/other/test",
                json={"client_request_id": "conc-test-1"},
            )
            assert r_conflict.status_code == 409 and r_conflict.json()["code"] == "idempotency_conflict"
            release_http.set()
            r1 = f1.result(timeout=5)
            assert r1.status_code == 200 and r1.json()["model_available"] is True
        assert len(http_calls) == 1
        assert main_client.post(
            "/api/settings/providers/deepseek-default/test",
            json={"client_request_id": "conc-test-1"},
        ).json() == r1.json()
        assert len(http_calls) == 1
    finally:
        release_http.set()
        server.shutdown()
        server.server_close()
        t.join(timeout=2)

    # 2. Concurrent export
    rid = main_client.post(
        "/api/research",
        json={"title": "Conc export", "topic": "Concurrency", "mode": "demo", "client_request_id": "conc-proj"},
    ).json()["id"]
    entered_export = threading.Event()
    release_export = threading.Event()
    original_snapshot = store.snapshot
    snapshot_calls = 0

    def slow_snapshot(research_id):
        nonlocal snapshot_calls
        snapshot_calls += 1
        entered_export.set()
        assert release_export.wait(timeout=5)
        return original_snapshot(research_id)

    monkeypatch.setattr(store, "snapshot", slow_snapshot)
    with ThreadPoolExecutor(max_workers=2) as pool:
        ef1 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).post(
                f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "conc-export-1"}
            )
        )
        assert entered_export.wait(timeout=5)
        ef2 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).post(
                f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "conc-export-1"}
            )
        )
        er2 = ef2.result(timeout=5)
        assert er2.status_code == 409 and er2.json()["code"] == "idempotency_in_progress"
        release_export.set()
        er1 = ef1.result(timeout=5)
        assert er1.status_code == 200
    monkeypatch.undo()
    assert snapshot_calls == 1
    assert len(store.list("artifact", rid)) == 1

    # 3. Concurrent command (retry): runs once, GET /api/commands/{id} returns 404 while in-flight
    p = store.start_project(rid)
    task = store.pending_tasks()[0]
    store.finish_task(task["id"], error={"code": "arbitration_needs_external_input", "message": "wait"})
    store.update_project(rid, status="blocked")

    entered_ctrl = threading.Event()
    release_ctrl = threading.Event()
    orig_allows = app.state.control.allows_progress

    def slow_allows(*args):
        entered_ctrl.set()
        assert release_ctrl.wait(timeout=5)
        return orig_allows(*args)

    monkeypatch.setattr(app.state.control, "allows_progress", slow_allows)
    with ThreadPoolExecutor(max_workers=2) as pool:
        cf1 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).post(
                f"/api/research/{rid}/commands", json={"kind": "retry", "client_request_id": "conc-cmd-1"}
            )
        )
        assert entered_ctrl.wait(timeout=5)
        assert main_client.get("/api/commands/conc-cmd-1").status_code == 404
        cf2 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).post(
                f"/api/research/{rid}/commands", json={"kind": "retry", "client_request_id": "conc-cmd-1"}
            )
        )
        cr2 = cf2.result(timeout=5)
        assert cr2.status_code == 409 and cr2.json()["code"] == "idempotency_in_progress"
        release_ctrl.set()
        cr1 = cf1.result(timeout=5)
        assert cr1.status_code == 202
    monkeypatch.undo()
    assert store.get("task", task["id"])["recovery_generation"] == 1
    assert len([e for e in store.events(rid) if e["type"] == "research.resumed"]) == 1

    # 4. Concurrent credential_delete: side effect runs once
    entered_del = threading.Event()
    release_del = threading.Event()
    del_calls = []
    orig_delete = CredentialService.delete

    def slow_delete(self, provider_id):
        del_calls.append(provider_id)
        entered_del.set()
        assert release_del.wait(timeout=5)
        return orig_delete(self, provider_id)

    monkeypatch.setattr(CredentialService, "delete", slow_delete)
    with ThreadPoolExecutor(max_workers=2) as pool:
        df1 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).delete(
                "/api/settings/providers/deepseek-default/credential?client_request_id=conc-del-1"
            )
        )
        assert entered_del.wait(timeout=5)
        df2 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).delete(
                "/api/settings/providers/deepseek-default/credential?client_request_id=conc-del-1"
            )
        )
        dr2 = df2.result(timeout=5)
        assert dr2.status_code == 409 and dr2.json()["code"] == "idempotency_in_progress"
        release_del.set()
        dr1 = df1.result(timeout=5)
        assert dr1.status_code == 200
    monkeypatch.undo()
    assert del_calls == ["deepseek-default"]

    # 5. Concurrent save_provider: DPAPI prepare runs once, zero orphan files
    entered_prep = threading.Event()
    release_prep = threading.Event()
    prep_calls = []

    def slow_prepare(self, secret):
        prep_calls.append(secret)
        entered_prep.set()
        assert release_prep.wait(timeout=5)
        return {
            "credential_ref": "credential-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "credential_mask": f"••••{secret[-4:]}",
            "configured": True,
            "credential_updated_at": "2026-12-05T00:00:00Z",
            "credential_disabled": False,
        }

    monkeypatch.setattr(CredentialService, "prepare", slow_prepare)
    latest_ver = main_client.get("/api/settings/providers").json()["items"][0]["version"]
    body = {"version": latest_ver, "api_key": "sk-CONC-PREPARE-9999", "client_request_id": "conc-prov-1"}
    with ThreadPoolExecutor(max_workers=2) as pool:
        pf1 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).put("/api/settings/providers/deepseek-default", json=body)
        )
        assert entered_prep.wait(timeout=5)
        pf2 = pool.submit(
            lambda: _thread_client(app, cookies, csrf).put("/api/settings/providers/deepseek-default", json=body)
        )
        pr2 = pf2.result(timeout=5)
        assert pr2.status_code == 409 and pr2.json()["code"] == "idempotency_in_progress"
        release_prep.set()
        pr1 = pf1.result(timeout=5)
        assert pr1.status_code == 200
    assert len(prep_calls) == 1
    assert _ad_hoc_doc_count(store) == 0


def test_failed_external_io_releases_reservation_for_safe_retry(tmp_path, monkeypatch, messages_server):
    base, routes, received = messages_server
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    control = FakeControl(allowed=False)
    app, c, _ = _make_app(tmp_path, control=control)
    store = app.state.store

    # 1. save_provider failure (version_conflict) releases reservation + discards prepared dpapi
    discarded = []
    monkeypatch.setattr(
        CredentialService,
        "prepare",
        lambda self, secret: {
            "credential_ref": "credential-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "credential_mask": f"••••{secret[-4:]}",
            "configured": True,
            "credential_updated_at": "2026-12-05T00:00:00Z",
            "credential_disabled": False,
        },
    )
    monkeypatch.setattr(CredentialService, "discard", lambda self, ref: discarded.append(ref) if ref else None)

    bad_prov = c.put(
        "/api/settings/providers/deepseek-default",
        json={"version": 999, "base_url": base + "/anthropic", "api_key": "sk-RETRY-KEY-1234", "client_request_id": "retry-prov"},
    )
    assert bad_prov.status_code == 409 and bad_prov.json()["code"] == "version_conflict"
    assert "credential-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" in discarded
    assert _idempotency_rows(store, "provider:deepseek-default") == []

    real_ver = c.get("/api/settings/providers").json()["items"][0]["version"]
    good_prov = c.put(
        "/api/settings/providers/deepseek-default",
        json={"version": real_ver, "base_url": base + "/anthropic", "api_key": "sk-RETRY-KEY-1234", "client_request_id": "retry-prov"},
    )
    assert good_prov.status_code == 200

    # 2. provider_test failure (missing credential 422) releases reservation so retry succeeds
    # Clear the mock credential_ref from step 1 so env fallback applies when DEEPSEEK_API_KEY is set below.
    store.patch("provider", "deepseek-default", configured=False, credential_ref=None)
    bad_test = c.post("/api/settings/providers/deepseek-default/test", json={"client_request_id": "retry-test"})
    assert bad_test.status_code == 422 and bad_test.json()["code"] == "credential_missing"
    assert _idempotency_rows(store, "provider_test") == []

    routes["/anthropic/v1/messages"] = (
        200,
        {"id": "msg-ok", "type": "message", "role": "assistant", "model": "deepseek-flash", "content": [{"type": "text", "text": "OK"}]},
    )
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-RETRY-ENV-KEY-5678")
    good_test = c.post("/api/settings/providers/deepseek-default/test", json={"client_request_id": "retry-test"})
    assert good_test.status_code == 200 and good_test.json()["model_available"] is True

    # 3. command failure (control_denied 409) releases reservation so retry succeeds
    rid = c.post(
        "/api/research",
        json={"title": "Retry cmd", "topic": "Cmd failure", "mode": "demo", "client_request_id": "retry-cmd-proj"},
    ).json()["id"]
    store.start_project(rid)
    bad_cmd = c.post(f"/api/research/{rid}/commands", json={"kind": "pause", "client_request_id": "retry-cmd"})
    assert bad_cmd.status_code == 409 and bad_cmd.json()["code"] == "control_denied"
    assert _idempotency_rows(store, "command") == []

    control.allowed = True
    good_cmd = c.post(f"/api/research/{rid}/commands", json={"kind": "pause", "client_request_id": "retry-cmd"})
    assert good_cmd.status_code == 202

    # 4. export failure (zip write OSError) releases reservation so retry succeeds
    orig_zip = zipfile.ZipFile

    def fail_zip(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(zipfile, "ZipFile", fail_zip)
    bad_exp = c.post(f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "retry-exp"})
    assert bad_exp.status_code == 503
    assert _idempotency_rows(store, "export") == []
    assert not list((tmp_path / "artifacts" / rid).glob("*.tmp"))

    monkeypatch.setattr(zipfile, "ZipFile", orig_zip)
    good_exp = c.post(f"/api/research/{rid}/exports", json={"kind": "all", "client_request_id": "retry-exp"})
    assert good_exp.status_code == 200

    # 5. credential_delete failure (404 missing provider) releases reservation so retry succeeds once created
    bad_del = c.delete("/api/settings/providers/custom-p/credential?client_request_id=retry-del")
    assert bad_del.status_code == 404
    assert _idempotency_rows(store, "credential_delete") == []

    assert c.put(
        "/api/settings/providers/custom-p",
        json={"base_url": "https://custom.example/anthropic", "client_request_id": "create-custom"},
    ).status_code == 200
    good_del = c.delete("/api/settings/providers/custom-p/credential?client_request_id=retry-del")
    assert good_del.status_code == 200


@pytest.mark.asyncio
async def test_async_idempotency_releases_reservation_on_cancellation(tmp_path):
    store = Store(tmp_path)
    started = asyncio.Event()
    never = asyncio.Event()

    async def cancelled_work():
        started.set()
        await never.wait()
        return {"ok": True}

    task = asyncio.create_task(
        run_idempotent_async(store, "provider_test", "cancel-req-1", {"provider_id": "deepseek-default"}, cancelled_work)
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert _idempotency_rows(store, "provider_test") == []

    async def ok_work():
        return {"ok": True}

    result = await run_idempotent_async(
        store, "provider_test", "cancel-req-1", {"provider_id": "deepseek-default"}, ok_work
    )
    assert result == {"ok": True}


def test_preexisting_4col_idempotency_table_and_reservation_ownership(tmp_path):
    db_path = tmp_path / "business.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "CREATE TABLE idempotency (scope TEXT NOT NULL, request_id TEXT NOT NULL, request_hash TEXT NOT NULL, result TEXT NOT NULL, PRIMARY KEY(scope,request_id))"
        )
        from backend.persistence.idempotency import payload_hash

        conn.execute(
            "INSERT INTO idempotency VALUES(?,?,?,?)",
            ("team", "pre-existing-team", payload_hash({"n": 2}), json.dumps({"n": 2, "version": 1})),
        )
        conn.commit()

    store = Store(tmp_path)
    # 4-column table must still have exact 4 columns and replay existing row
    with store.connect() as c:
        cols = [row[1] for row in c.execute("PRAGMA table_info(idempotency)").fetchall()]
    assert cols == ["scope", "request_id", "request_hash", "result"]
    assert store.idempotent("team", "pre-existing-team", {"n": 2}, lambda _c: {"n": 999}) == {"n": 2, "version": 1}

    # Reservation ownership check: stale token cannot release or overwrite another holder's reservation
    res1 = store.reserve_idempotency("custom", "owned-1", {"a": 1})
    assert not res1.replayed
    store.release_idempotency(res1)
    res2 = store.reserve_idempotency("custom", "owned-1", {"a": 1})
    assert res2.token != res1.token
    store.release_idempotency(res1)  # Must NOT delete res2
    with pytest.raises(StoreError) as exc_info:
        store.complete_idempotency(res1, {"stale": True})
    assert exc_info.value.code == "idempotency_state_invalid"
    assert store.complete_idempotency(res2, {"fresh": True}) == {"fresh": True}


def test_missing_request_id_rejected_consistently_and_legacy_doc_fallback_works(tmp_path):
    app, c, _ = _make_app(tmp_path)
    store = app.state.store
    rid = c.post(
        "/api/research",
        json={"title": "Legacy", "topic": "Compat", "mode": "demo", "client_request_id": "legacy-proj"},
    ).json()["id"]

    # Missing request ID -> 422 request_id_required across all write endpoints
    missing_calls = [
        c.put("/api/settings/team", json={**c.get("/api/settings/team").json()}),
        c.put("/api/settings/providers/deepseek-default", json={"version": 1, "base_url": "https://api.deepseek.com/anthropic"}),
        c.delete("/api/settings/providers/deepseek-default/credential"),
        c.post("/api/settings/providers/deepseek-default/test", json={}),
        c.post("/api/research", json={"title": "No ID", "topic": "No ID"}),
        c.delete(f"/api/research/{rid}"),
        c.post(f"/api/research/{rid}/restore", json={}),
        c.post(f"/api/research/{rid}/commands", json={"kind": "pause"}),
        c.post(f"/api/research/{rid}/exports", json={"kind": "all"}),
    ]
    for resp in missing_calls:
        assert resp.status_code == 422, resp.text
        assert resp.json()["code"] == "request_id_required"

    # Pre-upgrade legacy `documents` rows remain readable for replay/conflict without writing new docs
    store.put("command", "legacy-cmd", {"command_id": "legacy-cmd", "kind": "pause", "status": "applied", "version": 1}, rid)
    assert c.post(f"/api/research/{rid}/commands", json={"kind": "pause", "client_request_id": "legacy-cmd"}).json()["command_id"] == "legacy-cmd"
    assert c.get("/api/commands/legacy-cmd").json()["kind"] == "pause"
    assert c.post(f"/api/research/{rid}/commands", json={"kind": "resume", "client_request_id": "legacy-cmd"}).status_code == 409

    store.put("provider_test", "legacy-test", {"provider_id": "deepseek-default", "model_available": True})
    assert c.post("/api/settings/providers/deepseek-default/test", json={"client_request_id": "legacy-test"}).json()["model_available"] is True
    assert c.post("/api/settings/providers/other/test", json={"client_request_id": "legacy-test"}).status_code == 409

    store.put("credential_delete", "legacy-del", {"id": "deepseek-default", "credential_disabled": True})
    assert c.delete("/api/settings/providers/deepseek-default/credential?client_request_id=legacy-del").json()["credential_disabled"] is True
    assert c.delete("/api/settings/providers/other/credential?client_request_id=legacy-del").status_code == 409
