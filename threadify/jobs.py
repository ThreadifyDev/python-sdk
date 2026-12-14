from __future__ import annotations

import asyncio
import contextlib
import copy
import inspect
import json
import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, overload

from threadify.models import (
    ACTION_JOB_COMPLETE,
    ACTION_JOB_FAIL,
    ACTION_JOB_HEARTBEAT,
    ACTION_JOB_RELEASE,
    ACTION_JOB_STEP_LOAD,
    ACTION_JOB_STEP_SAVE,
    ACTION_REGISTER_JOBS,
    DEFAULT_STEP_CONCURRENCY,
    FIELD_ACTION,
    FIELD_CODE,
    FIELD_CONTEXT,
    FIELD_REASON,
    FIELD_REFS,
    FIELD_SERVICE_NAME,
    FIELD_STEP_NAME,
    MAX_STEP_CONCURRENCY,
    MIN_STEP_CONCURRENCY,
    STATUS_SUCCESS,
)
from threadify.step import SubStepContext

if TYPE_CHECKING:
    from threadify.connection import Connection

_DURATION_PART_RE = re.compile(r"(\d+)(ms|s|m|h|d)")
_DEFAULT_HEARTBEAT_INTERVAL_MS = 20_000
_STEP_RPC_TIMEOUT = 30.0
_COMPLETE_RPC_TIMEOUT = 30.0
_HEARTBEAT_RPC_TIMEOUT = 10.0
_FAIL_RPC_TIMEOUT = 10.0
_RELEASE_RPC_TIMEOUT = 5.0
_LEASE_LOST_CODE = "lease_lost"


class NonRetryableError(Exception):
    """Raise inside a job's run(ctx) to fail the run immediately without retrying."""

    non_retryable: bool = True

    def __init__(self, message: str = "Non-retryable job error"):
        super().__init__(str(message))
        self.non_retryable = True


class JobLeaseLostError(Exception):
    """Raised by ctx.step() when the Engine has revoked the worker's lease."""


def parse_duration_ms(
    value: str | int | float | timedelta | None,
    label: str = "duration",
) -> int:
    """Parse a duration string ("5m", "30s", "1h30m"), timedelta, or positive ms number."""
    if value is None or value == "":
        return 0
    if isinstance(value, bool):
        raise TypeError(
            f"{label} must be a duration string (e.g. '5m', '30s'), timedelta, or milliseconds"
        )
    if isinstance(value, timedelta):
        ms = int(value.total_seconds() * 1000)
        if ms <= 0:
            raise ValueError(f"{label} must be a positive duration")
        return ms
    if isinstance(value, (int, float)):
        if not math.isfinite(value) or value <= 0:
            raise TypeError(f"{label} must be a positive number of milliseconds or duration string")
        return int(math.floor(value))
    if not isinstance(value, str):
        raise TypeError(
            f"{label} must be a duration string (e.g. '5m', '30s'), timedelta, or milliseconds"
        )
    trimmed = value.strip()
    if not trimmed:
        return 0
    total = 0
    consumed = 0
    for match in _DURATION_PART_RE.finditer(trimmed):
        if match.start() != consumed:
            raise TypeError(f'Invalid {label} duration "{value}"')
        consumed = match.end()
        n = int(match.group(1))
        unit = match.group(2)
        if unit == "ms":
            total += n
        elif unit == "s":
            total += n * 1000
        elif unit == "m":
            total += n * 60 * 1000
        elif unit == "h":
            total += n * 60 * 60 * 1000
        elif unit == "d":
            total += n * 24 * 60 * 60 * 1000
    if consumed != len(trimmed) or total <= 0:
        raise TypeError(f'Invalid {label} duration "{value}"')
    return total


def _normalize_json(value: Any, label: str) -> Any:
    if value is None:
        return None
    try:
        serialized = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise NonRetryableError(f"{label} must be plain JSON: {exc}") from exc
    return json.loads(serialized)


def _freeze_value(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze_value(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_value(v) for v in value)
    return value


@dataclass(frozen=True)
class StepRetryOptions:
    """Retry configuration for a triggered step."""

    attempts: int = 0
    backoff: str | int | float | timedelta | None = None


@dataclass(frozen=True)
class JobSnapshotStep:
    """One recorded step in the thread snapshot supplied to a job run."""

    name: str
    status: str
    context: Any
    actor: str
    service: str
    at: str
    retries: int


@dataclass(frozen=True)
class JobThreadSnapshot:
    """Read-only thread snapshot available inside a job run."""

    id: str = ""
    rulebook: str = ""
    status: str = ""
    started_at: str = ""
    parent_id: str | None = None
    refs: Any = field(default_factory=lambda: MappingProxyType({}))
    tags: tuple[str, ...] = ()
    steps: tuple[JobSnapshotStep, ...] = ()

    def step(self, name: str) -> JobSnapshotStep | None:
        for st in reversed(self.steps):
            if st.name == name:
                return st
        return None

    def steps_named(self, name: str) -> list[JobSnapshotStep]:
        return [st for st in self.steps if st.name == name]

    def has(self, name: str) -> bool:
        return self.step(name) is not None

    def succeeded(self, name: str) -> bool:
        st = self.step(name)
        return st is not None and st.status == STATUS_SUCCESS


@dataclass(frozen=True)
class JobTriggerInfo:
    """Metadata describing the rulebook event that triggered the job run."""

    rulebook: str = ""
    rulebook_version: int = 0
    rule: str = ""
    trigger_type: str = ""
    event_id: str = ""
    step_name: str | None = None


@dataclass(frozen=True)
class JobRunMeta:
    """Metadata for the current execution attempt of an app job."""

    id: str
    attempt: int
    version: str


@dataclass(frozen=True)
class TriggeredStepDefinition:
    """Triggered step registered with ``Threadify.connect(..., steps=[...])``."""

    name: str
    description: str
    version: str
    input_schema: dict[str, Any] | None
    timeout_ms: int
    retry_attempts: int
    retry_backoff_ms: int
    run: Callable[[TriggeredStepContext], Any]
    trigger_only: Literal[True] = field(default=True, init=False)


def _build_thread_snapshot(data: dict[str, Any] | None) -> JobThreadSnapshot:
    raw = data or {}
    steps_out: list[JobSnapshotStep] = []
    for item in raw.get("steps") or []:
        if not isinstance(item, dict):
            continue
        steps_out.append(
            JobSnapshotStep(
                name=str(item.get("name") or ""),
                status=str(item.get("status") or ""),
                context=_freeze_value(copy.deepcopy(item.get("context") or {})),
                actor=str(item.get("actor") or ""),
                service=str(item.get("service") or ""),
                at=str(item.get("at") or ""),
                retries=int(item.get("retries") or 0),
            )
        )
    raw_refs = raw.get("refs") or {}
    refs = {str(k): str(v) for k, v in raw_refs.items()} if isinstance(raw_refs, dict) else {}
    raw_parent = raw.get("parentId") or refs.get("linkedThread:parent")
    parent_id = (
        str(raw_parent).strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
    )
    tags = tuple(str(t) for t in (raw.get("tags") or []))
    return JobThreadSnapshot(
        id=str(raw.get("id") or ""),
        rulebook=str(raw.get("rulebook") or ""),
        status=str(raw.get("status") or ""),
        started_at=str(raw.get("startedAt") or ""),
        parent_id=parent_id,
        refs=MappingProxyType(refs),
        tags=tags,
        steps=tuple(steps_out),
    )


def _build_trigger_info(data: dict[str, Any] | None) -> JobTriggerInfo:
    raw = data or {}
    step_name = raw.get("stepName")
    return JobTriggerInfo(
        rulebook=str(raw.get("rulebook") or ""),
        rulebook_version=int(raw.get("rulebookVersion") or 0),
        rule=str(raw.get("rule") or ""),
        trigger_type=str(raw.get("triggerType") or ""),
        event_id=str(raw.get("eventId") or ""),
        step_name=str(step_name) if step_name is not None else None,
    )


@overload
def step(
    name: str,
    callback: Callable[[TriggeredStepContext], Any],
    *,
    trigger_only: Literal[True],
    description: str = "",
    version: str | int | None = None,
    input_schema: dict[str, Any] | None = None,
    timeout: str | int | float | timedelta | None = None,
    retries: StepRetryOptions | dict[str, Any] | None = None,
) -> TriggeredStepDefinition: ...


@overload
def step(
    name: str,
    callback: None = None,
    *,
    trigger_only: Literal[True],
    description: str = "",
    version: str | int | None = None,
    input_schema: dict[str, Any] | None = None,
    timeout: str | int | float | timedelta | None = None,
    retries: StepRetryOptions | dict[str, Any] | None = None,
) -> Callable[[Callable[[TriggeredStepContext], Any]], TriggeredStepDefinition]: ...


def step(
    name: str,
    callback: Callable[[TriggeredStepContext], Any] | None = None,
    *,
    trigger_only: Literal[True],
    description: str = "",
    version: str | int | None = None,
    input_schema: dict[str, Any] | None = None,
    timeout: str | int | float | timedelta | None = None,
    retries: StepRetryOptions | dict[str, Any] | None = None,
) -> (
    TriggeredStepDefinition
    | Callable[[Callable[[TriggeredStepContext], Any]], TriggeredStepDefinition]
):
    """Declare a step for Engine dispatch, directly or as @step(name, trigger_only=True)."""
    if trigger_only is not True:
        raise TypeError("step() requires trigger_only=True")
    if not isinstance(name, str) or not name.strip():
        raise TypeError("step() needs a non-empty name")
    trimmed = name.strip()

    timeout_ms = parse_duration_ms(timeout, "timeout")
    retry_attempts = 0
    retry_backoff_ms = 0
    if retries is not None:
        if isinstance(retries, StepRetryOptions):
            attempts = retries.attempts
            backoff = retries.backoff
        elif isinstance(retries, dict):
            attempts = retries.get("attempts", 0)
            backoff = retries.get("backoff")
        else:
            raise TypeError(f'Step "{trimmed}" retries must be StepRetryOptions or a dict')

        if attempts is not None and attempts != 0:
            if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
                raise TypeError(f'Step "{trimmed}" retries.attempts must be a positive integer')
            retry_attempts = attempts
        if backoff is not None:
            retry_backoff_ms = parse_duration_ms(backoff, "retries.backoff")

    normalized_schema: dict[str, Any] | None = None
    if input_schema is not None:
        norm = _normalize_json(input_schema, f'Step "{trimmed}" input_schema')
        if not isinstance(norm, dict):
            raise TypeError(f'Step "{trimmed}" input_schema must be a JSON object')
        normalized_schema = norm

    version_str = str(version).strip() if version is not None else ""
    desc_str = description if isinstance(description, str) else ""

    def _finish(fn: Callable[[TriggeredStepContext], Any]) -> TriggeredStepDefinition:
        if not callable(fn):
            raise TypeError(f'Step "{trimmed}" needs a callable callback')
        return TriggeredStepDefinition(
            name=trimmed,
            description=desc_str,
            version=version_str,
            input_schema=normalized_schema,
            timeout_ms=timeout_ms,
            retry_attempts=retry_attempts,
            retry_backoff_ms=retry_backoff_ms,
            run=fn,
        )

    if callback is not None:
        return _finish(callback)
    return _finish


class _RunEntry:
    def __init__(self, run_id: str, lease_token: str, job_name: str):
        self.run_id = run_id
        self.lease_token = lease_token
        self.job_name = job_name
        self.lease_lost = False
        self.heartbeat_task: asyncio.Task[None] | None = None
        self.task: asyncio.Task[None] | None = None

    def stop_heartbeat(self) -> None:
        if self.heartbeat_task is not None and not self.heartbeat_task.done():
            self.heartbeat_task.cancel()


class TriggeredStepContext(SubStepContext):
    """Step outcomes, trigger input and durable checkpoints for one attempt."""

    def __init__(
        self,
        *,
        conn: Connection,
        entry: _RunEntry,
        run: JobRunMeta,
        input_data: Any,
        trigger: JobTriggerInfo,
        thread: JobThreadSnapshot,
    ):
        super().__init__(entry.job_name)
        self._conn = conn
        self._entry = entry
        self._run = run
        self._input = input_data
        self._trigger = trigger
        self._thread = thread
        self._step_seq = -1  # Slot 0 is the registered step. Child checkpoints start at 1.

    @property
    def run_id(self) -> str:
        return self._entry.run_id

    @property
    def run(self) -> JobRunMeta:
        return self._run

    @property
    def input(self) -> Any:
        return self._input

    @property
    def trigger(self) -> JobTriggerInfo:
        return self._trigger

    @property
    def thread(self) -> JobThreadSnapshot:
        return self._thread

    @property
    def lease_lost(self) -> bool:
        return self._entry.lease_lost

    async def step(
        self,
        name: str,
        fn: Callable[[], Any],
        *,
        context: Callable[[Any], dict[str, Any] | None] | None = None,
        refs: Callable[[Any], dict[str, str] | None] | None = None,
        private_keys: Sequence[str] | None = None,
    ) -> Any:
        """Execute a durable, checkpointed step inside the job."""
        if not isinstance(name, str) or not name.strip():
            raise TypeError("ctx.step(name, fn) requires a non-empty step name")
        if not callable(fn):
            raise TypeError(f'ctx.step("{name}", fn) requires a callable function')
        if self._entry.lease_lost:
            raise JobLeaseLostError("Job lease lost")

        trimmed_name = name.strip()
        if self._step_seq >= 0 and trimmed_name == self.step_name:
            raise NonRetryableError("A checkpoint cannot repeat its parent step name")
        self._step_seq += 1
        seq = self._step_seq

        try:
            loaded = await self._conn._request(
                {
                    FIELD_ACTION: ACTION_JOB_STEP_LOAD,
                    "runId": self._entry.run_id,
                    "leaseToken": self._entry.lease_token,
                    "seq": seq,
                    FIELD_STEP_NAME: trimmed_name,
                },
                timeout=_STEP_RPC_TIMEOUT,
            )
        except Exception as exc:
            if _is_lease_lost_error(exc):
                self._entry.lease_lost = True
                raise JobLeaseLostError("Job lease lost") from exc
            raise

        if loaded.get("hit"):
            return loaded.get("result")

        raw_result = fn()
        if inspect.isawaitable(raw_result):
            raw_result = await raw_result

        normalized_res = _normalize_json(raw_result, f'step "{trimmed_name}" result')

        has_custom_context = context is not None
        wrapped_result = False
        if has_custom_context:
            if not callable(context):
                raise TypeError(f'ctx.step("{trimmed_name}") context must be callable')
            custom = context(normalized_res)
            if custom is None:
                context_val: dict[str, Any] = {"ok": True}
            elif not isinstance(custom, dict):
                raise TypeError(f'ctx.step("{trimmed_name}") context() must return a dict')
            else:
                context_val = _normalize_json(custom, f'step "{trimmed_name}" context')
        elif raw_result is None:
            context_val = {"ok": True}
            wrapped_result = True
        elif isinstance(normalized_res, dict):
            context_val = normalized_res
        else:
            context_val = {"result": normalized_res}
            wrapped_result = True

        refs_val: dict[str, str] | None = None
        if refs is not None:
            if not callable(refs):
                raise TypeError(f'ctx.step("{trimmed_name}") refs must be callable')
            raw_refs = refs(normalized_res)
            if raw_refs is not None:
                if not isinstance(raw_refs, dict):
                    raise TypeError(f'ctx.step("{trimmed_name}") refs() must return a string map')
                refs_val = {}
                for k, v in raw_refs.items():
                    trimmed_key = str(k).strip()
                    if not trimmed_key or v is None:
                        continue
                    lower_key = trimmed_key.lower()
                    if lower_key.startswith("threadify.") or lower_key.startswith("linkedthread:"):
                        raise ValueError(
                            f'ctx.step("{trimmed_name}") refs() cannot set reserved ref "{trimmed_key}"'
                        )
                    refs_val[trimmed_key] = str(v)

        save_msg: dict[str, Any] = {
            FIELD_ACTION: ACTION_JOB_STEP_SAVE,
            "runId": self._entry.run_id,
            "leaseToken": self._entry.lease_token,
            "seq": seq,
            FIELD_STEP_NAME: trimmed_name,
            "result": normalized_res,
            FIELD_CONTEXT: context_val,
            "wrappedResult": wrapped_result,
            "hasCustomContext": has_custom_context,
        }
        if refs_val:
            save_msg[FIELD_REFS] = refs_val
        if private_keys:
            save_msg["privateKeys"] = [str(k) for k in private_keys]

        try:
            await self._conn._request(save_msg, timeout=_STEP_RPC_TIMEOUT)
        except Exception as exc:
            if _is_lease_lost_error(exc):
                self._entry.lease_lost = True
                raise JobLeaseLostError("Job lease lost") from exc
            raise

        return normalized_res


def _is_lease_lost_error(exc: BaseException) -> bool:
    if isinstance(exc, JobLeaseLostError):
        return True
    response = getattr(exc, "response", None)
    if isinstance(response, dict) and response.get(FIELD_CODE) == _LEASE_LOST_CODE:
        return True
    if getattr(exc, "code", None) == _LEASE_LOST_CODE:
        return True
    return False


class AppJobRunner:
    """Manages app job registration, concurrency, execution, heartbeats, and shutdown."""

    def __init__(self, conn: Connection):
        self._conn = conn
        self._jobs: dict[str, TriggeredStepDefinition] = {}
        self._concurrency: int = DEFAULT_STEP_CONCURRENCY
        self._in_flight: dict[str, _RunEntry] = {}
        self._draining: bool = False

    @property
    def has_jobs(self) -> bool:
        return len(self._jobs) > 0

    async def register(
        self,
        jobs: Sequence[TriggeredStepDefinition],
        concurrency: int = DEFAULT_STEP_CONCURRENCY,
    ) -> list[str]:
        if (
            isinstance(concurrency, bool)
            or not isinstance(concurrency, int)
            or not (MIN_STEP_CONCURRENCY <= concurrency <= MAX_STEP_CONCURRENCY)
        ):
            raise ValueError(
                f"step_concurrency must be an integer between {MIN_STEP_CONCURRENCY} and {MAX_STEP_CONCURRENCY}"
            )

        local_map: dict[str, TriggeredStepDefinition] = {}
        specs: list[dict[str, Any]] = []
        for definition in jobs:
            if not isinstance(definition, TriggeredStepDefinition):
                raise TypeError("Every entry in steps must be created with step(...)")
            if definition.name in local_map:
                raise ValueError(f'Duplicate step name "{definition.name}" passed to connect()')
            local_map[definition.name] = definition

            spec: dict[str, Any] = {"name": definition.name}
            if definition.description:
                spec["description"] = definition.description
            if definition.version:
                spec["version"] = definition.version
            if definition.input_schema is not None:
                spec["inputSchema"] = definition.input_schema
            if definition.timeout_ms > 0:
                spec["timeoutMs"] = definition.timeout_ms
            if definition.retry_attempts > 0:
                spec["retryAttempts"] = definition.retry_attempts
            if definition.retry_backoff_ms > 0:
                spec["retryBackoffMs"] = definition.retry_backoff_ms
            specs.append(spec)

        self._concurrency = concurrency
        self._jobs = local_map

        if not specs:
            return []

        req_msg: dict[str, Any] = {
            FIELD_ACTION: ACTION_REGISTER_JOBS,
            "concurrency": self._concurrency,
            "jobs": specs,
        }
        if self._conn.service_name:
            req_msg[FIELD_SERVICE_NAME] = self._conn.service_name

        try:
            res = await self._conn._request(req_msg, timeout=10.0)
        except BaseException:
            self._jobs = {}
            raise
        return list(res.get("jobs") or [])

    async def reregister(self) -> list[str]:
        if not self._jobs:
            return []
        return await self.register(list(self._jobs.values()), self._concurrency)

    def handle_job_run(self, msg: dict[str, Any]) -> None:
        run_id = msg.get("runId")
        lease_token = msg.get("leaseToken")
        job_name = msg.get("job")
        if not run_id or not lease_token or not job_name:
            return

        if self._draining:
            asyncio.ensure_future(
                self._send_release(str(run_id), str(lease_token), "worker shutting down")
            )
            return

        definition = self._jobs.get(str(job_name))
        if definition is None:
            asyncio.ensure_future(
                self._send_fail(
                    str(run_id),
                    str(lease_token),
                    f'Worker does not have job "{job_name}" registered',
                    True,
                )
            )
            return

        if len(self._in_flight) >= self._concurrency:
            asyncio.ensure_future(
                self._send_release(str(run_id), str(lease_token), "worker at concurrency limit")
            )
            return

        entry = _RunEntry(str(run_id), str(lease_token), str(job_name))
        hb_ms = msg.get("heartbeatIntervalMs")
        hb_interval = (
            float(hb_ms) / 1000.0
            if isinstance(hb_ms, (int, float)) and not isinstance(hb_ms, bool) and hb_ms > 0
            else _DEFAULT_HEARTBEAT_INTERVAL_MS / 1000.0
        )

        entry.heartbeat_task = asyncio.ensure_future(self._heartbeat_loop(entry, hb_interval))
        entry.task = asyncio.ensure_future(self._run_wrapper(definition, msg, entry))
        self._in_flight[entry.run_id] = entry

    async def _heartbeat_loop(self, entry: _RunEntry, interval: float) -> None:
        try:
            while not entry.lease_lost and self._conn.is_connected:
                await asyncio.sleep(interval)
                if entry.lease_lost or not self._conn.is_connected:
                    return
                try:
                    await self._conn._request(
                        {
                            FIELD_ACTION: ACTION_JOB_HEARTBEAT,
                            "runId": entry.run_id,
                            "leaseToken": entry.lease_token,
                        },
                        timeout=_HEARTBEAT_RPC_TIMEOUT,
                    )
                except Exception as exc:
                    if _is_lease_lost_error(exc):
                        entry.lease_lost = True
                        return
        except asyncio.CancelledError:
            return

    async def _run_wrapper(
        self, definition: TriggeredStepDefinition, msg: dict[str, Any], entry: _RunEntry
    ) -> None:
        try:
            await self._execute_run(definition, msg, entry)
        finally:
            entry.stop_heartbeat()
            if entry.heartbeat_task is not None:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await entry.heartbeat_task
            self._in_flight.pop(entry.run_id, None)

    async def _execute_run(
        self, definition: TriggeredStepDefinition, msg: dict[str, Any], entry: _RunEntry
    ) -> None:
        attempt_raw = msg.get("attempt")
        attempt = (
            int(attempt_raw) if isinstance(attempt_raw, (int, float)) and attempt_raw > 0 else 1
        )
        version_raw = msg.get("version")
        version = (
            str(version_raw)
            if version_raw is not None and str(version_raw) != ""
            else definition.version
        )

        input_raw = msg.get("input")
        input_data = (
            _freeze_value(copy.deepcopy(input_raw))
            if isinstance(input_raw, dict)
            else MappingProxyType({})
        )
        trigger = _build_trigger_info(
            msg.get("trigger") if isinstance(msg.get("trigger"), dict) else None
        )
        thread_snap = _build_thread_snapshot(
            msg.get("thread") if isinstance(msg.get("thread"), dict) else None
        )

        ctx = TriggeredStepContext(
            conn=self._conn,
            entry=entry,
            run=JobRunMeta(id=entry.run_id, attempt=attempt, version=version),
            input_data=input_data,
            trigger=trigger,
            thread=thread_snap,
        )

        async def invoke() -> Any:
            try:
                output = definition.run(ctx)
                if inspect.isawaitable(output):
                    output = await output
            except BaseException:
                ctx._finish(True)
                raise
            ctx._finish(False)
            if ctx.status == "failed":
                raise NonRetryableError(ctx._metadata.get("message") or "Step failed")
            if ctx.status == "error":
                raise RuntimeError(ctx._metadata.get("message") or "Operation errored")
            return output

        try:
            output = await ctx.step(
                definition.name, invoke, context=lambda _: {**ctx.context, **ctx._metadata}
            )
            if entry.lease_lost:
                return
            complete_msg: dict[str, Any] = {
                FIELD_ACTION: ACTION_JOB_COMPLETE,
                "runId": entry.run_id,
                "leaseToken": entry.lease_token,
            }
            if output is not None:
                complete_msg["result"] = _normalize_json(output, "job result")
            await self._conn._request(complete_msg, timeout=_COMPLETE_RPC_TIMEOUT)
        except asyncio.CancelledError:
            if entry.lease_lost:
                return
            raise
        except Exception as exc:
            if entry.lease_lost or _is_lease_lost_error(exc):
                entry.lease_lost = True
                return
            is_non_retryable = isinstance(exc, NonRetryableError) or bool(
                getattr(exc, "non_retryable", False)
            )
            message = str(exc) or exc.__class__.__name__
            await self._send_fail(entry.run_id, entry.lease_token, message, not is_non_retryable)

    async def _send_fail(self, run_id: str, lease_token: str, error: str, retryable: bool) -> None:
        if not self._conn.is_connected:
            return
        try:
            await self._conn._request(
                {
                    FIELD_ACTION: ACTION_JOB_FAIL,
                    "runId": run_id,
                    "leaseToken": lease_token,
                    "error": error,
                    "retryable": retryable,
                },
                timeout=_FAIL_RPC_TIMEOUT,
            )
        except Exception:
            # Connection dropped; Engine releases runs on disconnect.
            pass

    async def _send_release(self, run_id: str, lease_token: str, reason: str) -> None:
        if not self._conn.is_connected:
            return
        try:
            await self._conn._request(
                {
                    FIELD_ACTION: ACTION_JOB_RELEASE,
                    "runId": run_id,
                    "leaseToken": lease_token,
                    FIELD_REASON: reason,
                },
                timeout=_RELEASE_RPC_TIMEOUT,
            )
        except Exception:
            # Best-effort; disconnect also releases the lease.
            pass

    async def drain(self, grace_seconds: float = 5.0) -> None:
        """Stop taking new runs, wait up to grace_seconds, and release remaining runs."""
        self._draining = True
        if not self._in_flight:
            return

        pending = [e.task for e in self._in_flight.values() if e.task is not None]
        if pending and grace_seconds > 0:
            await asyncio.wait(pending, timeout=grace_seconds)

        remaining = list(self._in_flight.values())
        if not remaining:
            return

        async def _release_entry(entry: _RunEntry) -> None:
            entry.lease_lost = True
            entry.stop_heartbeat()
            await self._send_release(entry.run_id, entry.lease_token, "worker shutting down")
            if entry.task is not None and not entry.task.done():
                entry.task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await entry.task

        await asyncio.gather(*(_release_entry(e) for e in remaining), return_exceptions=True)
