"""Pydantic request schemas and URL validation helpers for the local HTTP API."""
from __future__ import annotations

import ipaddress
import os
from typing import Literal
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from backend.adapters.provider_endpoints import DEFAULT_MESSAGES_BASE_URL, messages_base_url

MAX_PROVIDER_TEST_RESPONSE_BYTES = 1024 * 1024


class _ResponseTooLargeError(Exception):
    pass


def _url_port(url_str: str, default_port: int) -> int:
    parsed = urlparse(url_str)
    if parsed.port is not None:
        return parsed.port
    if parsed.scheme == "https":
        return 443
    if parsed.scheme == "http":
        return 80
    return default_port


def _internal_service_ports() -> set[int]:
    ports: set[int] = set()
    for env_var, default_url, fallback_port in (
        ("AUTORESEARCH_CONTROL_URL", "http://127.0.0.1:8766", 8766),
        ("AUTORESEARCH_RUNNER_URL", "http://127.0.0.1:8767", 8767),
    ):
        raw = os.environ.get(env_var) or default_url
        try:
            ports.add(_url_port(raw, fallback_port))
        except ValueError:
            ports.add(fallback_port)
    return ports


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid")
    client_request_id: str | None = Field(default=None, max_length=200)


class Team(Input):
    version: int | None = None
    n: int = Field(default=2, ge=1)
    m1: int = Field(default=2, ge=1)
    m2: int = Field(default=2, ge=1)
    k: int = Field(default=3, ge=1)
    boss_members: int = Field(default=3, ge=1)
    max_runtime_seconds: int = Field(default=3600, ge=1, le=31536000)
    model_concurrency: int = Field(default=4, ge=1)
    experiment_concurrency: int = Field(default=1, ge=1)
    watchdog_interval_minutes: int = Field(default=10, ge=1, strict=True)


class Research(Input):
    title: str = Field(min_length=1, max_length=200)
    topic: str = Field(min_length=1, max_length=10000)
    description: str = Field(default="", max_length=50000)
    team: dict | None = None
    provider_config_id: str = "deepseek-default"
    max_runtime_seconds: int | None = Field(default=None, ge=1, le=31536000)
    mode: Literal["live", "demo"] = "live"
    workspace_path: str | None = Field(default=None, max_length=4000)
    model_concurrency: int | None = Field(default=None, ge=1)
    experiment_concurrency: int | None = Field(default=None, ge=1)

    @model_validator(mode="before")
    @classmethod
    def ignore_legacy_resource_profile(cls, value):
        if isinstance(value, dict):
            value = dict(value)
            value.pop("resource_profile_id", None)
        return value

    @field_validator("topic")
    @classmethod
    def meaningful_topic(cls, value):
        if not value.strip():
            raise ValueError("请输入研究题目")
        return value.strip()

    @field_validator("title")
    @classmethod
    def meaningful_title(cls, value):
        if not value.strip():
            raise ValueError("请填写任务名称")
        return value.strip()


class Provider(Input):
    version: int | None = None
    name: str = Field(default="DeepSeek", min_length=1, max_length=100)
    display_name: str = Field(default="DeepSeek V4.1 Flash", min_length=1, max_length=200)
    model: str = Field(default="deepseek-flash", min_length=1, max_length=200)
    base_url: str = DEFAULT_MESSAGES_BASE_URL
    api_key: str | None = Field(default=None, max_length=10000, repr=False)

    @field_validator("base_url")
    @classmethod
    def valid_url(cls, value):
        parsed = urlparse(value)
        try:
            port = parsed.port
        except ValueError as exc:
            raise ValueError("Base URL 端口无效") from exc
        if parsed.scheme not in {"https", "http"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError("Base URL 必须是有效的 HTTP(S) 地址，且不包含凭据或查询参数")
        host = parsed.hostname
        try:
            addr = ipaddress.ip_address(host)
        except ValueError:
            addr = None
        if addr is not None:
            mapped = getattr(addr, "ipv4_mapped", None)
            if addr.is_unspecified or (mapped is not None and mapped.is_unspecified):
                raise ValueError("Base URL 不能使用未指定地址")
            if addr.is_link_local or (mapped is not None and mapped.is_link_local):
                raise ValueError("Base URL 不能指向链路本地或元数据地址")
        if parsed.scheme == "http" and host not in {"localhost", "127.0.0.1", "::1"}:
            raise ValueError("远程模型服务必须使用 HTTPS")
        is_loopback = host.rstrip(".") == "localhost" or (
            addr is not None and (addr.is_loopback or (getattr(addr, "ipv4_mapped", None) is not None and addr.ipv4_mapped.is_loopback))
        )
        effective_port = port if port is not None else (443 if parsed.scheme == "https" else 80)
        if is_loopback and effective_port in _internal_service_ports():
            raise ValueError("Base URL 不能指向 AutoResearch 内部服务端口")
        return messages_base_url(value)


class Command(Input):
    kind: Literal["pause", "resume", "retry", "recover", "rebind_credential"]
    provider_config_id: str | None = None


class Export(Input):
    kind: Literal["all", "report", "submissions", "conversations"] = "all"
