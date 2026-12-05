"""Model provider configuration, credential lifecycle, and connection testing routes."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os

import httpx
from fastapi import APIRouter, Request

from apps.api.deps import _public, app_store, get_store, require_request_id
from apps.api.schemas import MAX_PROVIDER_TEST_RESPONSE_BYTES, Input, Provider, _ResponseTooLargeError
from backend.adapters.provider_endpoints import messages_url
from backend.adapters.token_limits import CONNECTION_OUTPUT_TOKENS
from backend.persistence import StoreError, now
from backend.persistence.idempotency import run_idempotent_async
from backend.services.credentials import CredentialService, redact, redact_value

router = APIRouter()


@router.get("/api/settings/providers")
def providers(request: Request):
    s = get_store(request)
    credentials = CredentialService(request.app.state.data_dir, s)
    return {"items": [_public(credentials.public(p)) for p in s.list("provider")]}


@router.put("/api/settings/providers/{provider_id}")
def save_provider(provider_id: str, body: Provider, request: Request):
    s = get_store(request)
    root = request.app.state.data_dir
    rid = require_request_id(request, body)
    # Hash inputs only; no plaintext key enters idempotency storage.
    payload = body.model_dump(exclude={"client_request_id", "api_key"})
    payload["credential_digest"] = hashlib.sha256((body.api_key or "").encode()).hexdigest()
    service = CredentialService(root, s)
    prepared: dict = {}
    old_ref = None

    def work():
        nonlocal prepared
        prepared = service.prepare(body.api_key) if body.api_key else {}
        return prepared

    def save(c, prep):
        nonlocal old_ref
        old = s._get(c, "provider", provider_id)
        if old and (body.version is None or old["version"] != body.version):
            raise StoreError("version_conflict", "模型配置已变化，请重新读取后保存")
        if old and not body.api_key and messages_url(body.base_url) != messages_url(old.get("base_url")):
            has_env_key = (
                provider_id == "deepseek-default"
                and not old.get("credential_disabled")
                and bool(os.environ.get("DEEPSEEK_API_KEY"))
            )
            if old.get("configured") or old.get("credential_ref") or has_env_key:
                raise StoreError(
                    "credential_required_on_endpoint_change",
                    "修改模型服务地址时必须重新提供 API Key，不能复用旧地址凭据",
                    422,
                )
        values = {
            **(old or {}),
            **body.model_dump(exclude={"client_request_id", "api_key", "version"}),
            **prep,
            "test_status": "untested",
        }
        values.setdefault("credential_version", 0)
        if prep:
            values["credential_version"] = (old or {}).get("credential_version", 0) + 1
            old_ref = (old or {}).get("credential_ref")
        return service.public(s._put(c, "provider", provider_id, values))

    try:
        result = s.idempotent_io(
            f"provider:{provider_id}",
            rid,
            payload,
            work,
            save,
            conflict_message="同一请求 ID 的配置发生变化",
        )
    except BaseException:
        service.discard(prepared.get("credential_ref"))
        raise
    service.discard(old_ref)
    return result


@router.delete("/api/settings/providers/{provider_id}/credential")
def delete_credential(provider_id: str, request: Request, client_request_id: str | None = None):
    rid = require_request_id(request, query_id=client_request_id, message="删除凭据需要幂等请求 ID")
    s = get_store(request)
    root = request.app.state.data_dir

    def work():
        result = CredentialService(root, s).delete(provider_id)
        result["impact"] = "受影响的研究已阻塞新增模型调用；已注入的环境变量凭据请在启动环境中移除。"
        return result

    return s.idempotent_io(
        "credential_delete",
        rid,
        {"provider_id": provider_id},
        work,
        legacy_kind="credential_delete",
        legacy_match=lambda doc: doc.get("id") in {None, provider_id},
        conflict_message="请求 ID 已用于其他凭据删除操作",
    )


@router.post("/api/settings/providers/{provider_id}/test")
async def test_provider(provider_id: str, body: Input, request: Request):
    rid = require_request_id(request, body)
    app = request.app
    root = app.state.data_dir
    s = await asyncio.to_thread(app_store, app)

    async def async_work():
        p = await asyncio.to_thread(s.get, "provider", provider_id)
        if not p:
            raise StoreError("provider_not_found", "模型配置不存在", 404)
        secret = await asyncio.to_thread(CredentialService(root, s).get_secret, provider_id)
        if not secret:
            raise StoreError("credential_missing", "请先配置 API Key", 422)
        result = {
            "provider_id": provider_id,
            "credential_valid": False,
            "model_available": False,
            "streaming_contract_verified": False,
            "tools_contract_verified": False,
            "tested_at": now(),
            "test_kind": "messages_model_call",
        }
        try:
            async with httpx.AsyncClient(timeout=30, follow_redirects=False, trust_env=False) as client:
                async with client.stream(
                    "POST",
                    messages_url(p.get("base_url")),
                    headers={"x-api-key": secret, "anthropic-version": "2023-06-01"},
                    json={
                        "model": p["model"],
                        "messages": [{"role": "user", "content": "Reply OK."}],
                        "max_tokens": CONNECTION_OUTPUT_TOKENS,
                        "stream": False,
                        "thinking": {"type": "disabled"},
                    },
                ) as response:
                    result["http_status"] = response.status_code
                    result["credential_valid"] = True if response.is_success else False if response.status_code in {401, 403} else None
                    if response.is_success:
                        content_length = response.headers.get("content-length")
                        if content_length is not None:
                            try:
                                if int(content_length) > MAX_PROVIDER_TEST_RESPONSE_BYTES:
                                    raise _ResponseTooLargeError()
                            except ValueError:
                                pass
                        chunks = []
                        total_bytes = 0
                        async for chunk in response.aiter_bytes():
                            total_bytes += len(chunk)
                            if total_bytes > MAX_PROVIDER_TEST_RESPONSE_BYTES:
                                raise _ResponseTooLargeError()
                            chunks.append(chunk)
                        data = json.loads(b"".join(chunks))
                        valid_message = (
                            isinstance(data, dict)
                            and data.get("type") == "message"
                            and isinstance(data.get("content"), list)
                            and any(
                                isinstance(part, dict)
                                and part.get("type") == "text"
                                and isinstance(part.get("text"), str)
                                and part["text"].strip()
                                for part in data["content"]
                            )
                        )
                        result["model_available"] = bool(valid_message)
                        if valid_message:
                            returned_model = data.get("model")
                            if isinstance(returned_model, str):
                                result["returned_model"] = redact(returned_model, secret)[:200]
                            result["message"] = "Messages 最小模型调用成功；工具与流式合同尚未验证"
                        elif isinstance(data, dict) and data.get("type") == "message" and data.get("stop_reason") == "max_tokens":
                            result["error_code"] = "model_response_truncated"
                            result["message"] = "服务已响应，但输出达到 token 上限前未生成有效文本；本次测试未通过，请增加测试输出额度后重试"
                        else:
                            result["message"] = "Messages 响应格式无效：需要 type=message 且包含非空 text 内容；连接测试未通过"
                    elif response.status_code == 404:
                        result["message"] = "Messages 接口返回 HTTP 404；DeepSeek 官方地址应为 https://api.deepseek.com/anthropic，自定义服务需支持 /v1/messages"
                    else:
                        result["message"] = f"Messages 服务返回 HTTP {response.status_code}，请检查凭据、模型名称及 Messages 地址"
        except _ResponseTooLargeError:
            result["error_code"] = "response_too_large"
            result["message"] = "Messages 响应体超过 1 MiB 上限，连接测试未通过"
        except Exception as exc:
            result["message"] = f"连接测试失败：{type(exc).__name__}"
        return redact_value(result, secret)

    def commit_test(c, result):
        provider = s._get(c, "provider", provider_id)
        if provider is not None:
            s._put(
                c,
                "provider",
                provider_id,
                {**provider, "test_status": "passed" if result["model_available"] else "failed", "last_test": result},
            )
        return result

    return await run_idempotent_async(
        s,
        "provider_test",
        rid,
        {"provider_id": provider_id},
        async_work,
        commit_test,
        legacy_kind="provider_test",
        legacy_match=lambda doc: doc.get("provider_id") == provider_id,
        conflict_message="请求 ID 已用于其他模型配置",
    )
