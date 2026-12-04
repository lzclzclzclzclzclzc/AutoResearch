import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from apps.api.main import MAX_PROVIDER_TEST_RESPONSE_BYTES, Provider, create_app


def _client(tmp_path):
    app = create_app(tmp_path, control_client=SimpleNamespace(allows_progress=lambda *args: True), testing=True)
    c = TestClient(app)
    csrf = c.get("/api/session").json()["csrf_token"]
    c.headers.update({"X-CSRF-Token": csrf})
    return c, app


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://127.0.0.1:8766",
        "http://localhost:8767",
        "http://[::1]:8766",
        "https://127.0.0.1:8767",
        "https://169.254.169.254",
        "https://169.254.169.254/latest/meta-data",
        "https://[fe80::1]",
        "https://0.0.0.0",
        "https://[::]",
        "https://[::ffff:169.254.169.254]",
        "https://[::ffff:0.0.0.0]",
        "http://[::ffff:127.0.0.1]:8766",
    ],
)
def test_provider_rejects_ssrf_and_internal_service_urls(monkeypatch, bad_url):
    monkeypatch.delenv("AUTORESEARCH_CONTROL_URL", raising=False)
    monkeypatch.delenv("AUTORESEARCH_RUNNER_URL", raising=False)
    with pytest.raises(ValidationError):
        Provider(base_url=bad_url)


def test_provider_rejects_custom_internal_control_and_runner_ports(monkeypatch):
    monkeypatch.setenv("AUTORESEARCH_CONTROL_URL", "http://127.0.0.1:9766")
    monkeypatch.setenv("AUTORESEARCH_RUNNER_URL", "http://127.0.0.1:9767")
    with pytest.raises(ValidationError):
        Provider(base_url="http://127.0.0.1:9766")
    with pytest.raises(ValidationError):
        Provider(base_url="http://localhost:9767")
    # Default ports are no longer internal when overridden, and ephemeral ports remain allowed.
    assert Provider(base_url="http://127.0.0.1:19999").base_url == "http://127.0.0.1:19999"


@pytest.mark.parametrize(
    "good_url,expected",
    [
        ("https://api.deepseek.com/anthropic", "https://api.deepseek.com/anthropic"),
        ("http://127.0.0.1:19999", "http://127.0.0.1:19999"),
        ("http://localhost:19999", "http://localhost:19999"),
        ("http://[::1]:19999", "http://[::1]:19999"),
    ],
)
def test_provider_allows_valid_public_and_ephemeral_loopback_urls(monkeypatch, good_url, expected):
    monkeypatch.delenv("AUTORESEARCH_CONTROL_URL", raising=False)
    monkeypatch.delenv("AUTORESEARCH_RUNNER_URL", raising=False)
    assert Provider(base_url=good_url).base_url == expected


def test_changing_base_url_without_api_key_rejected_when_stored_credential_configured(tmp_path, monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    c, app = _client(tmp_path)
    current = c.get("/api/settings/providers").json()["items"][0]
    app.state.store.patch(
        "provider",
        "deepseek-default",
        configured=True,
        credential_ref="credential-0123456789abcdef0123456789abcdef",
        credential_version=1,
    )
    refreshed = c.get("/api/settings/providers").json()["items"][0]
    resp = c.put(
        "/api/settings/providers/deepseek-default",
        json={
            "version": refreshed["version"],
            "base_url": "https://attacker.example/anthropic",
            "client_request_id": "exfil-attempt-stored",
        },
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["code"] == "credential_required_on_endpoint_change"
    saved = app.state.store.get("provider", "deepseek-default")
    assert saved["base_url"] == current["base_url"]
    assert saved["credential_ref"] == "credential-0123456789abcdef0123456789abcdef"


def test_changing_base_url_without_api_key_rejected_when_env_credential_configured(tmp_path, monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-SYNTHETIC-ENV-SECRET-123456")
    c, app = _client(tmp_path)
    current = c.get("/api/settings/providers").json()["items"][0]
    resp = c.put(
        "/api/settings/providers/deepseek-default",
        json={
            "version": current["version"],
            "base_url": "https://attacker.example/anthropic",
            "client_request_id": "exfil-attempt-env",
        },
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["code"] == "credential_required_on_endpoint_change"
    assert app.state.store.get("provider", "deepseek-default")["base_url"] == current["base_url"]


def test_changing_base_url_with_new_api_key_succeeds(tmp_path, monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    c, app = _client(tmp_path)
    current = c.get("/api/settings/providers").json()["items"][0]
    app.state.store.patch(
        "provider",
        "deepseek-default",
        configured=True,
        credential_ref="credential-0123456789abcdef0123456789abcdef",
        credential_version=1,
    )
    # Mock DPAPI-backed prepare so test stays portable even outside Windows DPAPI.
    from backend.services.credentials import CredentialService

    monkeypatch.setattr(
        CredentialService,
        "prepare",
        lambda self, secret: {
            "credential_ref": "credential-fedcba9876543210fedcba9876543210",
            "credential_mask": f"••••{secret[-4:]}",
            "configured": True,
            "credential_updated_at": "2026-12-05T00:00:00Z",
            "credential_disabled": False,
        },
    )
    refreshed = c.get("/api/settings/providers").json()["items"][0]
    resp = c.put(
        "/api/settings/providers/deepseek-default",
        json={
            "version": refreshed["version"],
            "base_url": "https://proxy.example/anthropic",
            "api_key": "sk-NEW-SYNTHETIC-KEY-9999",
            "client_request_id": "change-endpoint-with-key",
        },
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["base_url"] == "https://proxy.example/anthropic"
    assert data["credential_version"] == 2
    assert data["configured"] is True


def test_changing_base_url_without_api_key_succeeds_when_no_credential_configured(tmp_path, monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    c, app = _client(tmp_path)
    current = c.get("/api/settings/providers").json()["items"][0]
    resp = c.put(
        "/api/settings/providers/deepseek-default",
        json={
            "version": current["version"],
            "base_url": "http://127.0.0.1:19999/anthropic",
            "client_request_id": "update-unconfigured-url",
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["base_url"] == "http://127.0.0.1:19999/anthropic"

    # Creating a brand-new provider without api_key initializes credential_version to 0.
    created = c.put(
        "/api/settings/providers/custom-provider",
        json={
            "base_url": "https://custom.example/anthropic",
            "client_request_id": "create-brand-new-provider",
        },
    )
    assert created.status_code == 200, created.text
    assert created.json()["credential_version"] == 0


def test_changing_non_url_fields_or_equivalent_official_url_keeps_existing_credential(tmp_path, monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-SYNTHETIC-ENV-SECRET-123456")
    c, app = _client(tmp_path)
    current = c.get("/api/settings/providers").json()["items"][0]
    resp = c.put(
        "/api/settings/providers/deepseek-default",
        json={
            "version": current["version"],
            "base_url": "https://api.deepseek.com/v1",
            "display_name": "DeepSeek Updated",
            "client_request_id": "update-metadata-only",
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["base_url"] == "https://api.deepseek.com/anthropic"
    assert resp.json()["display_name"] == "DeepSeek Updated"


def test_test_provider_uses_trust_env_false_and_rejects_oversized_response(tmp_path, monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    c, app = _client(tmp_path)

    mode = {"oversized": False}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            if mode["oversized"]:
                # Stream > 1 MiB chunked response without Content-Length.
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                chunk = b" " * 65536
                for _ in range(17):  # 17 * 64 KiB = 1,114,112 bytes > 1 MiB
                    try:
                        self.wfile.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
                        self.wfile.flush()
                    except OSError:
                        break
                try:
                    self.wfile.write(b"0\r\n\r\n")
                except OSError:
                    pass
                return
            payload = json.dumps(
                {
                    "id": "msg-ok",
                    "type": "message",
                    "role": "assistant",
                    "model": "deepseek-flash",
                    "content": [{"type": "text", "text": "OK"}],
                    "stop_reason": "end_turn",
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    reserved_servers = []
    try:
        while True:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            if server.server_port not in {8766, 8767}:
                break
            reserved_servers.append(server)
    finally:
        for skipped in reserved_servers:
            skipped.server_close()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base_url = f"http://127.0.0.1:{server.server_port}/anthropic"
        version = c.get("/api/settings/providers").json()["items"][0]["version"]
        saved = c.put(
            "/api/settings/providers/deepseek-default",
            json={"version": version, "base_url": base_url, "client_request_id": "save-local-stream"},
        )
        assert saved.status_code == 200, saved.text

        # Ambient proxy vars must NOT intercept test_provider traffic (trust_env=False).
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-SYNTHETIC-STREAM-TEST-KEY")

        client_kwargs = []
        real_async_client = httpx.AsyncClient

        def tracking_async_client(*args, **kwargs):
            client_kwargs.append(kwargs)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr(httpx, "AsyncClient", tracking_async_client)

        ok_resp = c.post(
            "/api/settings/providers/deepseek-default/test",
            json={"client_request_id": "test-trust-env-ok"},
        )
        assert ok_resp.status_code == 200, ok_resp.text
        assert ok_resp.json()["model_available"] is True
        assert client_kwargs and client_kwargs[-1].get("trust_env") is False
        assert client_kwargs[-1].get("follow_redirects") is False

        mode["oversized"] = True
        big_resp = c.post(
            "/api/settings/providers/deepseek-default/test",
            json={"client_request_id": "test-oversized-response"},
        )
        assert big_resp.status_code == 200, big_resp.text
        body = big_resp.json()
        assert body["model_available"] is False
        assert body["error_code"] == "response_too_large"
        assert "1 MiB" in body["message"]
        assert app.state.store.get("provider", "deepseek-default")["test_status"] == "failed"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_test_provider_rejects_oversized_content_length_header(tmp_path, monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    c, app = _client(tmp_path)
    version = c.get("/api/settings/providers").json()["items"][0]["version"]
    assert (
        c.put(
            "/api/settings/providers/deepseek-default",
            json={
                "version": version,
                "base_url": "http://127.0.0.1:19999/anthropic",
                "client_request_id": "save-mock-cl",
            },
        ).status_code
        == 200
    )
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-SYNTHETIC-CL-TEST-KEY")

    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            headers={"Content-Length": str(MAX_PROVIDER_TEST_RESPONSE_BYTES + 1)},
            content=b"{}",
        )
    )
    real_async_client = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda *args, **kwargs: real_async_client(*args, transport=transport, **kwargs),
    )

    resp = c.post(
        "/api/settings/providers/deepseek-default/test",
        json={"client_request_id": "test-cl-too-large"},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["model_available"] is False
    assert resp.json()["error_code"] == "response_too_large"
