"""Unified transactional idempotency helpers backed by the SQLite `idempotency` table."""
from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

_IN_PROGRESS_MARKER = "__autoresearch_idempotency_state__"
_IN_PROGRESS_STATE = "in_progress"


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def payload_hash(payload: Any) -> str:
    """Return a deterministic SHA-256 hex digest for an idempotency payload."""
    return hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()


def _encode_in_progress(token: str) -> str:
    return _canonical({
        _IN_PROGRESS_MARKER: _IN_PROGRESS_STATE,
        "token": token,
        "started_at": _now(),
    })


def _parse_in_progress_token(raw_result: str) -> str | None:
    try:
        parsed = json.loads(raw_result)
    except (TypeError, ValueError):
        return None
    if isinstance(parsed, dict) and parsed.get(_IN_PROGRESS_MARKER) == _IN_PROGRESS_STATE:
        return str(parsed.get("token") or "")
    return None


def _store_error(code: str, message: str, status: int = 409):
    from backend.persistence.store import StoreError
    return StoreError(code, message, status)


@dataclass(frozen=True)
class IdempotencyReservation:
    """Reservation handle returned by Phase 1 before executing external I/O."""

    scope: str
    request_id: str
    request_hash: str
    token: str
    cached_result: Any = None
    replayed: bool = False


class IdempotencyStoreMixin:
    """Single-TX and two-phase transactional idempotency on `idempotency(scope, request_id, request_hash, result)`."""

    def _persist_idempotency_result(
        self,
        c,
        scope: str,
        request_id: str,
        request_hash: str,
        result: Any,
        *,
        expected_token: str | None = None,
    ) -> None:
        serialized = _canonical(result)
        if expected_token is None:
            c.execute(
                "INSERT INTO idempotency(scope,request_id,request_hash,result) VALUES(?,?,?,?)",
                (scope, request_id, request_hash, serialized),
            )
            return
        c.execute(
            "UPDATE idempotency SET result=? WHERE scope=? AND request_id=?",
            (serialized, scope, request_id),
        )

    def _check_existing_idempotency(
        self,
        c,
        scope: str,
        request_id: str,
        req_hash: str,
        *,
        legacy_kind: str | None = None,
        legacy_match: Callable[[dict[str, Any]], bool] | None = None,
        conflict_message: str | None = None,
    ) -> tuple[bool, Any]:
        row = c.execute(
            "SELECT request_hash,result FROM idempotency WHERE scope=? AND request_id=?",
            (scope, request_id),
        ).fetchone()
        if row is not None:
            if row["request_hash"] != req_hash:
                raise _store_error("idempotency_conflict", conflict_message or "相同请求 ID 的内容发生变化", 409)
            if _parse_in_progress_token(row["result"]) is not None:
                raise _store_error("idempotency_in_progress", "相同请求 ID 正在处理中，请稍后重试", 409)
            return True, json.loads(row["result"])
        if legacy_kind is not None:
            legacy = self._get(c, legacy_kind, request_id)
            if legacy is not None:
                if legacy_match is not None and not legacy_match(legacy):
                    raise _store_error("idempotency_conflict", conflict_message or "相同请求 ID 的内容发生变化", 409)
                return True, legacy
        return False, None

    def idempotent(
        self,
        scope: str,
        request_id: str,
        payload: Any,
        action: Callable[[Any], Any],
        *,
        legacy_kind: str | None = None,
        legacy_match: Callable[[dict[str, Any]], bool] | None = None,
        conflict_message: str | None = None,
    ) -> Any:
        """Execute a DB-only idempotent action atomically in one SQLite write transaction."""
        if not request_id:
            raise _store_error("request_id_required", "需要幂等请求 ID", 422)
        req_hash = payload_hash(payload)
        with self.connect(True) as c:
            replayed, cached = self._check_existing_idempotency(
                c,
                scope,
                request_id,
                req_hash,
                legacy_kind=legacy_kind,
                legacy_match=legacy_match,
                conflict_message=conflict_message,
            )
            if replayed:
                return cached
            result = action(c)
            self._persist_idempotency_result(c, scope, request_id, req_hash, result)
            return result

    def reserve_idempotency(
        self,
        scope: str,
        request_id: str,
        payload: Any,
        *,
        legacy_kind: str | None = None,
        legacy_match: Callable[[dict[str, Any]], bool] | None = None,
        conflict_message: str | None = None,
    ) -> IdempotencyReservation:
        """Phase 1: atomically replay cached results, reject conflicts/in-flight duplicates, or reserve a slot."""
        if not request_id:
            raise _store_error("request_id_required", "需要幂等请求 ID", 422)
        req_hash = payload_hash(payload)
        with self.connect(True) as c:
            replayed, cached = self._check_existing_idempotency(
                c,
                scope,
                request_id,
                req_hash,
                legacy_kind=legacy_kind,
                legacy_match=legacy_match,
                conflict_message=conflict_message,
            )
            if replayed:
                return IdempotencyReservation(
                    scope=scope,
                    request_id=request_id,
                    request_hash=req_hash,
                    token="",
                    cached_result=cached,
                    replayed=True,
                )
            token = uuid.uuid4().hex
            c.execute(
                "INSERT INTO idempotency(scope,request_id,request_hash,result) VALUES(?,?,?,?)",
                (scope, request_id, req_hash, _encode_in_progress(token)),
            )
            return IdempotencyReservation(
                scope=scope,
                request_id=request_id,
                request_hash=req_hash,
                token=token,
                replayed=False,
            )

    def complete_idempotency(
        self,
        reservation: IdempotencyReservation,
        result_or_fn: Any,
    ) -> Any:
        """Phase 2: atomically apply DB state changes (if any) and finalize the reservation result."""
        if reservation.replayed:
            return reservation.cached_result
        with self.connect(True) as c:
            row = c.execute(
                "SELECT request_hash,result FROM idempotency WHERE scope=? AND request_id=?",
                (reservation.scope, reservation.request_id),
            ).fetchone()
            if (
                row is None
                or row["request_hash"] != reservation.request_hash
                or _parse_in_progress_token(row["result"]) != reservation.token
            ):
                raise _store_error("idempotency_state_invalid", "幂等请求状态异常，请重试", 409)
            result = result_or_fn(c) if callable(result_or_fn) else result_or_fn
            self._persist_idempotency_result(
                c,
                reservation.scope,
                reservation.request_id,
                reservation.request_hash,
                result,
                expected_token=reservation.token,
            )
            return result

    def release_idempotency(self, reservation: IdempotencyReservation) -> None:
        """Release an owned in-flight reservation after failure so the caller can safely retry."""
        if reservation.replayed or not reservation.token:
            return
        with self.connect(True) as c:
            row = c.execute(
                "SELECT result FROM idempotency WHERE scope=? AND request_id=?",
                (reservation.scope, reservation.request_id),
            ).fetchone()
            if row is not None and _parse_in_progress_token(row["result"]) == reservation.token:
                c.execute(
                    "DELETE FROM idempotency WHERE scope=? AND request_id=?",
                    (reservation.scope, reservation.request_id),
                )

    def idempotent_io(
        self,
        scope: str,
        request_id: str,
        payload: Any,
        work: Callable[[], Any],
        commit: Callable[[Any, Any], Any] | None = None,
        *,
        legacy_kind: str | None = None,
        legacy_match: Callable[[dict[str, Any]], bool] | None = None,
        conflict_message: str | None = None,
    ) -> Any:
        """Run a two-phase idempotent workflow with external I/O outside the SQLite write lock."""
        reservation = self.reserve_idempotency(
            scope,
            request_id,
            payload,
            legacy_kind=legacy_kind,
            legacy_match=legacy_match,
            conflict_message=conflict_message,
        )
        if reservation.replayed:
            return reservation.cached_result
        try:
            outcome = work()
            if commit is None:
                return self.complete_idempotency(reservation, outcome)
            return self.complete_idempotency(reservation, lambda c: commit(c, outcome))
        except BaseException:
            try:
                self.release_idempotency(reservation)
            except Exception:
                pass
            raise

    def get_idempotent_result(
        self,
        scope: str,
        request_id: str,
        *,
        legacy_kind: str | None = None,
    ) -> Any:
        """Fetch a completed idempotent result without exposing in-flight reservations."""
        with self.connect() as c:
            row = c.execute(
                "SELECT result FROM idempotency WHERE scope=? AND request_id=?",
                (scope, request_id),
            ).fetchone()
            if row is not None:
                if _parse_in_progress_token(row["result"]) is not None:
                    return None
                return json.loads(row["result"])
            if legacy_kind is not None:
                return self._get(c, legacy_kind, request_id)
        return None


async def run_idempotent_async(
    store,
    scope: str,
    request_id: str,
    payload: Any,
    async_work: Callable[[], Awaitable[Any]],
    commit: Callable[[Any, Any], Any] | None = None,
    *,
    legacy_kind: str | None = None,
    legacy_match: Callable[[dict[str, Any]], bool] | None = None,
    conflict_message: str | None = None,
) -> Any:
    """Async counterpart to `idempotent_io` for endpoints performing async network I/O."""
    reservation = await asyncio.to_thread(
        store.reserve_idempotency,
        scope,
        request_id,
        payload,
        legacy_kind=legacy_kind,
        legacy_match=legacy_match,
        conflict_message=conflict_message,
    )
    if reservation.replayed:
        return reservation.cached_result
    try:
        outcome = await async_work()
        if commit is None:
            return await asyncio.to_thread(store.complete_idempotency, reservation, outcome)
        return await asyncio.to_thread(store.complete_idempotency, reservation, lambda c: commit(c, outcome))
    except BaseException as exc:
        try:
            if isinstance(exc, asyncio.CancelledError):
                store.release_idempotency(reservation)
            else:
                await asyncio.to_thread(store.release_idempotency, reservation)
        except Exception:
            pass
        raise
