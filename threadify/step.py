"""Buffered step scopes. Only the outer scope sends an Engine request."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from threadify.models import (
    ACTION_RECORD_THREAD_EVENT,
    FIELD_ACTION,
    FIELD_CONTEXT,
    FIELD_FINISHED_AT,
    FIELD_IDEMPOTENCY_KEY,
    FIELD_MESSAGE,
    FIELD_SERVICE_NAME,
    FIELD_STARTED_AT,
    FIELD_STATUS,
    FIELD_STEP_NAME,
    FIELD_SUB_STEPS,
    FIELD_THREAD_ID,
    FIELD_THREADIFY_METADATA,
    STATUS_ERROR,
    STATUS_FAILED,
    STATUS_IN_PROGRESS,
    STATUS_SUCCESS,
    StepResult,
    SubStepData,
    now_iso,
)
from threadify.waiting import ThreadifyError, checked_validation, validate_timeout

if TYPE_CHECKING:
    from threadify.connection import Connection
    from threadify.thread import ThreadInstance


def _step_name(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("step_name must be a non-empty string")
    return name.strip()


class SubStepContext:
    """Local data and outcome for a scoped operation. No method sends a request."""

    def __init__(self, name: str):
        self._step_name = _step_name(name)
        self._active = True
        self._status = STATUS_IN_PROGRESS
        self._context: dict[str, str] = {}
        self._metadata: dict[str, Any] = {}

    def _check_active(self) -> None:
        if not self._active:
            raise RuntimeError("Step scope has already exited")

    @property
    def step_name(self) -> str:
        return self._step_name

    @property
    def status(self) -> str:
        return self._status

    @property
    def context(self) -> dict[str, str]:
        return dict(self._context)

    def add_context(self, data: dict[str, Any]) -> None:
        """Add stringified fields for rules and metrics."""
        self._check_active()
        if not isinstance(data, dict) or any(not isinstance(key, str) for key in data):
            raise TypeError("context must be a dictionary with string keys")
        self._context.update({key: str(value) for key, value in data.items()})

    def _mark(self, status: str, message: str | dict[str, Any] | None) -> None:
        self._check_active()
        if message is not None and not isinstance(message, (str, dict)):
            raise TypeError("message must be a string or dictionary")
        self._status = status
        if isinstance(message, dict):
            self._metadata = dict(message)
        else:
            self._metadata = {FIELD_MESSAGE: message} if message else {}

    def success(self, message: str | dict[str, Any] | None = None) -> None:
        """Set optional success details. Normal exit already implies success."""
        self._mark(STATUS_SUCCESS, message)

    def failed(self, message: str | dict[str, Any] | None = None) -> None:
        """Mark an expected business failure without interrupting the block."""
        self._mark(STATUS_FAILED, message)

    def error(self, message: str | dict[str, Any] | None = None) -> None:
        """Mark an observed error when the application handled the exception."""
        self._mark(STATUS_ERROR, message)

    def _finish(self, raised: bool) -> None:
        self._active = False
        if raised:
            # Do not copy the original exception, its message or a traceback into the report.
            if self._status not in (STATUS_FAILED, STATUS_ERROR):
                self._metadata = {}
            if not self._metadata.get(FIELD_MESSAGE):
                self._metadata[FIELD_MESSAGE] = "Operation errored"
            self._status = STATUS_ERROR
        elif self._status == STATUS_IN_PROGRESS:
            self._status = STATUS_SUCCESS


class StepContext(SubStepContext):
    """Context yielded by thread.step() and connection.step()."""

    def __init__(self, name: str):
        super().__init__(name)
        self.result: StepResult | None = None
        self.report_error: BaseException | None = None
        self._key = ""
        self._children: list[SubStepData] = []

    def idempotency_key(self, key: str) -> None:
        """Set the key for this report, overriding the invocation or context hash."""
        self._check_active()
        if not isinstance(key, str) or not key.strip():
            raise ValueError("idempotency key must be a non-empty string")
        self._key = key

    def sub_step(
        self, name: str, data: dict[str, Any] | None = None, status: str = STATUS_SUCCESS
    ) -> None:
        """Attach an already observed child event to the pending parent report."""
        self._check_active()
        if status not in (STATUS_SUCCESS, STATUS_FAILED):
            raise ValueError("sub-step status must be either 'success' or 'failed'")
        if data is not None and not isinstance(data, dict):
            raise TypeError("sub-step data must be a dictionary")
        self._children.append(SubStepData(name=_step_name(name), status=status, payload=data))

    @asynccontextmanager
    async def step(self, name: str) -> AsyncIterator[SubStepContext]:
        """Measure one child operation locally. Child events travel with the parent."""
        self._check_active()
        child = SubStepContext(name)
        start = time.monotonic()
        raised = True
        try:
            yield child
            raised = False
        finally:
            child._finish(raised)
            payload: dict[str, Any] = {"duration": int((time.monotonic() - start) * 1000)}
            if child._context:
                payload[FIELD_CONTEXT] = child.context
            if FIELD_MESSAGE in child._metadata:
                payload[FIELD_MESSAGE] = child._metadata[FIELD_MESSAGE]
            # The Engine accepts only success and failed for children.
            status = STATUS_SUCCESS if child.status == STATUS_SUCCESS else STATUS_FAILED
            self.sub_step(child.step_name, payload, status)


@asynccontextmanager
async def step_scope(
    connection: Connection,
    step_name: str,
    target: dict[str, Any],
    *,
    handle: ThreadInstance | None = None,
    service_name: str | None = None,
    wait_for: bool = False,
    timeout: float = 10.0,
) -> AsyncIterator[StepContext]:
    """Run one operation and report it once, with a key or an existing ID."""
    ctx = StepContext(step_name)
    validate_timeout(timeout)
    if not isinstance(wait_for, bool):
        raise TypeError("wait_for must be a boolean")
    if service_name is not None and (not isinstance(service_name, str) or not service_name.strip()):
        raise ValueError("service_name must be a non-empty string")
    if not connection.is_connected:
        raise ConnectionError("Threadify connection closed")
    event: dict[str, Any] = {
        FIELD_ACTION: ACTION_RECORD_THREAD_EVENT,
        **target,
        FIELD_STEP_NAME: ctx.step_name,
        FIELD_STARTED_AT: now_iso(),
        FIELD_SERVICE_NAME: service_name or connection.service_name,
    }
    if wait_for:
        event.update(waitFor=True, timeoutMs=math.ceil(timeout * 1000))
    # Reserve before yielding to user code. Concurrent same-name scopes may finish
    # in a different order from the order in which they entered.
    if handle is None:
        handle = connection._step_handle(target)
    if handle is not None:
        grant = handle._invocation_grants.pop(ctx.step_name, None)
        if grant:
            event["invocationId"] = grant.invocation_id

    # Drain the whole block, including the time before the report is sent.
    async with connection._track():
        raised = True
        try:
            yield ctx
            raised = False
        finally:
            ctx._finish(raised)
            try:
                ctx.result = await _report(connection, ctx, event, timeout)
            except (Exception, asyncio.CancelledError) as report_error:
                # A failed report must never replace the original exception or cancellation.
                ctx.report_error = report_error
                if not raised:
                    raise


async def _report(
    connection: Connection,
    ctx: StepContext,
    event: dict[str, Any],
    timeout: float,
) -> StepResult:
    event[FIELD_FINISHED_AT] = now_iso()
    event[FIELD_CONTEXT] = ctx.context
    event[FIELD_STATUS] = ctx.status
    if ctx._metadata:
        event[FIELD_THREADIFY_METADATA] = ctx._metadata
    if ctx._children:
        event[FIELD_SUB_STEPS] = [
            {"name": c.name, "status": c.status, "payload": c.payload, "recordedAt": c.recorded_at}
            for c in ctx._children
        ]
    wait_for = event.get("waitFor", False)
    key = ctx._key or event.get("invocationId") or _context_key(ctx.step_name, ctx._context)
    event[FIELD_IDEMPOTENCY_KEY] = key
    thread_key = event.get("threadKey", "")
    duplicate = False
    try:
        acknowledgement = await connection._request(event, timeout)
    except Exception as exc:
        exc.idempotency_key = key
        exc.invocation_id = event.get("invocationId", "")
        exc.thread_key = thread_key
        response = getattr(exc, "response", None) or {}
        if thread_key and response.get("message") == "Thread ID is required":
            raise ThreadifyError(
                "THREADIFY_UNSUPPORTED_ENGINE",
                "This Engine does not accept threadKey on steps",
                response=response,
                idempotency_key=key,
                thread_key=thread_key,
            ) from exc
        if wait_for or not is_duplicate_error(exc):
            raise
        acknowledgement = response
        duplicate = True

    validation = None
    step_id = acknowledgement.get("stepId", "")
    if wait_for:
        if not step_id:
            raise ThreadifyError(
                "THREADIFY_INVALID_WAIT_RESPONSE", "Engine did not return an event ID"
            )
        validation = checked_validation(acknowledgement.get("validation"), step_id)
    return StepResult(
        step_name=ctx.step_name,
        step_id=step_id,
        thread_id=event.get(FIELD_THREAD_ID) or acknowledgement.get(FIELD_THREAD_ID, ""),
        thread_key=thread_key,
        status=ctx.status,
        idempotency_key=key,
        timestamp=event[FIELD_FINISHED_AT],
        duplicate=duplicate,
        validation=validation,
    )


def _context_key(step_name: str, context: dict[str, str]) -> str:
    """Preserve the SDK's existing FNV-1a key for retries of the same operation."""
    context_json = "{" + ",".join(f'"{k}":"{v}"' for k, v in sorted(context.items())) + "}"
    return f"{_fnv1a_32((step_name + context_json).encode('utf-8')):08x}"


class DuplicateStepError(Exception):
    """Raised when a duplicate step is detected."""

    pass


def is_duplicate_error(error: Exception) -> bool:
    return isinstance(error, DuplicateStepError) or bool(getattr(error, "is_duplicate", False))


def _fnv1a_32(data: bytes) -> int:
    h = 0x811C9DC5
    for byte in data:
        h ^= byte
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h
