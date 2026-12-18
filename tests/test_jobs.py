from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import grpc
import pytest
from google.protobuf import json_format, message_factory

from threadify import (
    JobLeaseLostError,
    NonRetryableError,
    StepRetryOptions,
    Threadify,
    ThreadifyError,
    TriggeredStepContext,
    triggered_step,
)
from threadify._generated import sdk_pb2
from threadify.grpc_transport import _request as grpc_encode_request
from threadify.jobs import parse_duration_ms

_METHOD_TO_ACTION = {
    "Connect": "connect",
    "CloseConnection": "closeConnection",
    "Heartbeat": "heartbeat",
    "RegisterJobs": "register_jobs",
    "JobHeartbeat": "job_heartbeat",
    "JobStepLoad": "job_step_load",
    "JobStepSave": "job_step_save",
    "JobComplete": "job_complete",
    "JobFail": "job_fail",
    "JobRelease": "job_release",
}


def _op_response(fields: dict[str, Any], *, session_id: str = "") -> sdk_pb2.OperationResponse:
    res = sdk_pb2.OperationResponse(
        status=fields.get("status", ""),
        code=fields.get("code", ""),
        message=fields.get("message", ""),
        session_id=session_id,
    )
    json_format.ParseDict(fields, res.data)
    return res


class MockEngine:
    def __init__(self, handler):
        self._handler = handler
        self._server = None
        self._events: asyncio.Queue[sdk_pb2.OperationResponse | None] = asyncio.Queue()
        self.seen: list[dict[str, Any]] = []
        self.url: str = ""

    async def start(self) -> MockEngine:
        async def _watch(request, context):
            yield _op_response({"action": "ready", "status": "success"})
            while True:
                event = await self._events.get()
                if event is None:
                    return
                yield event

        async def _unary(name: str, request, context):
            fields = json_format.MessageToDict(request, always_print_fields_with_no_presence=True)
            action = _METHOD_TO_ACTION.get(name, name)
            msg = {"action": action, **fields}
            self.seen.append(msg)
            if name == "Connect":
                return _op_response(
                    {
                        "action": "connect",
                        "status": "success",
                        "ownerId": "u-1",
                        "companyId": "co-1",
                    },
                    session_id="mock-session",
                )
            if name == "CloseConnection":
                await self._events.put(None)
                return _op_response({"action": "closeConnection", "status": "success"})
            if name == "JobStepLoad" and msg.get("seq", 0) == 0:
                return _op_response(
                    {
                        "action": action,
                        "status": "success",
                        "requestId": msg.get("requestId", ""),
                        "hit": False,
                    }
                )
            if self._handler is not None:
                res = self._handler(msg)
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, dict):
                    return _op_response(res)
            return _op_response(
                {
                    "action": action,
                    "status": "success",
                    "requestId": msg.get("requestId", ""),
                }
            )

        handlers = {}
        service = sdk_pb2.DESCRIPTOR.services_by_name["ThreadifyService"]
        for method in service.methods:
            request_class = message_factory.GetMessageClass(method.input_type)
            if method.name == "Watch":
                handlers[method.name] = grpc.unary_stream_rpc_method_handler(
                    _watch,
                    request_deserializer=request_class.FromString,
                    response_serializer=lambda value: value.SerializeToString(),
                )
            else:

                async def invoke(request, context, name=method.name):
                    return await _unary(name, request, context)

                handlers[method.name] = grpc.unary_unary_rpc_method_handler(
                    invoke,
                    request_deserializer=request_class.FromString,
                    response_serializer=lambda value: value.SerializeToString(),
                )

        self._server = grpc.aio.server()
        self._server.add_generic_rpc_handlers(
            (grpc.method_handlers_generic_handler("threadify.v1.ThreadifyService", handlers),)
        )
        port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        self.url = f"http://127.0.0.1:{port}"
        return self

    async def push(self, msg: dict[str, Any]) -> None:
        await self._events.put(_op_response(msg))

    async def close(self) -> None:
        await self._events.put(None)
        if self._server is not None:
            await self._server.stop(None)


async def _wait_until(predicate, *, timeout: float = 2.0, desc: str = "condition") -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"Timed out waiting for {desc}")


@pytest.mark.asyncio
async def test_app_job_lifecycle_checkpoint_replay_and_output():
    completed_msg: dict[str, Any] | None = None
    save_msg: dict[str, Any] | None = None

    def handler(msg):
        nonlocal completed_msg, save_msg
        action = msg.get("action")
        req_id = msg.get("requestId")
        if action == "register_jobs":
            return {
                "action": "register_jobs",
                "status": "success",
                "requestId": req_id,
                "jobs": [j["name"] for j in msg.get("jobs", [])],
            }
        if action == "job_step_load":
            hit = msg.get("seq") == 1
            resp = {
                "action": "job_step_load",
                "status": "success",
                "requestId": req_id,
                "runId": msg["runId"],
                "hit": hit,
            }
            if hit:
                resp["result"] = {"id": "res-replayed", "ok": True}
            return resp
        if action == "job_step_save":
            if msg["seq"] != 0:
                save_msg = msg
            return {
                "action": "job_step_save",
                "status": "success",
                "requestId": req_id,
                "runId": msg["runId"],
            }
        if action == "job_complete":
            completed_msg = msg
            return {
                "action": "job_complete",
                "status": "success",
                "requestId": req_id,
                "runId": msg["runId"],
            }
        return None

    engine = await MockEngine(handler).start()
    try:
        step1_ran = False
        step2_ran = False

        async def fulfill_fn(ctx: TriggeredStepContext):
            nonlocal step1_ran, step2_ran
            assert ctx.run.id == "run-1"
            assert ctx.run.attempt == 2
            assert ctx.run.version == "3"
            assert ctx.thread.has("payment_received")
            assert ctx.thread.succeeded("payment_received")
            assert ctx.thread.parent_id == "parent-1"

            def do_step1():
                nonlocal step1_ran
                step1_ran = True
                return {"id": "res-fresh", "ok": True}

            reservation = await ctx.step(
                "inventory_reserved",
                do_step1,
                refs=lambda r: {"reservation_id": r["id"]},
            )
            assert reservation["id"] == "res-replayed"

            async def do_step2():
                nonlocal step2_ran
                step2_ran = True
                return {"trackingNumber": "TRK-42", "reservationId": reservation["id"]}

            shipment = await ctx.step(
                "shipment_dispatched",
                do_step2,
                refs=lambda r: {"tracking_no": r["trackingNumber"]},
                private_keys=["reservationId"],
            )
            return {"trackingNumber": shipment["trackingNumber"]}

        fulfill = triggered_step(
            "fulfill_paid_order",
            fulfill_fn,
            description="Reserve stock and dispatch",
            version="3",
            timeout="5m",
            input_schema={"type": "object", "required": ["orderId"]},
            retries=StepRetryOptions(attempts=4, backoff="10s"),
        )

        conn = await Threadify.connect(
            engine.url,
            "test-key",
            service_name="order-service",
            steps=[fulfill],
            step_concurrency=5,
        )
        try:
            reg_msg = next(m for m in engine.seen if m.get("action") == "register_jobs")
            assert reg_msg["concurrency"] == 5
            assert reg_msg["jobs"][0]["timeoutMs"] == 300_000
            assert reg_msg["jobs"][0]["retryAttempts"] == 4
            assert reg_msg["jobs"][0]["retryBackoffMs"] == 10_000

            await engine.push(
                {
                    "action": "job_run",
                    "runId": "run-1",
                    "leaseToken": "tok-1",
                    "job": "fulfill_paid_order",
                    "version": "3",
                    "attempt": 2,
                    "input": {"orderId": "ORD-1"},
                    "trigger": {
                        "rulebook": "orders",
                        "rulebookVersion": 1,
                        "rule": "on_paid",
                        "triggerType": "step",
                        "eventId": "ev-1",
                    },
                    "thread": {
                        "id": "th-1",
                        "rulebook": "orders",
                        "status": "active",
                        "refs": {"order_id": "ORD-1", "linkedThread:parent": "parent-1"},
                        "tags": ["vip"],
                        "steps": [
                            {
                                "name": "payment_received",
                                "status": "success",
                                "context": {},
                                "actor": "svc",
                                "service": "pay",
                                "at": "2026-12-11T00:00:00Z",
                                "retries": 0,
                            }
                        ],
                    },
                    "heartbeatIntervalMs": 5000,
                }
            )

            await _wait_until(lambda: completed_msg is not None, desc="job_complete")
            assert step1_ran is False
            assert step2_ran is True
            assert completed_msg is not None
            assert completed_msg["result"] == {"trackingNumber": "TRK-42"}
            roots = [m for m in engine.seen if m["action"] == "job_step_save" and m["seq"] == 0]
            assert len(roots) == 1
            assert roots[0]["stepName"] == "fulfill_paid_order"
            assert save_msg is not None
            assert save_msg["stepName"] == "shipment_dispatched"
            assert save_msg["privateKeys"] == ["reservationId"]
            assert save_msg["refs"] == {"tracking_no": "TRK-42"}
        finally:
            await conn.close()
    finally:
        await engine.close()


@pytest.mark.asyncio
async def test_non_retryable_error_and_graceful_close_release():
    fail_msg: dict[str, Any] | None = None
    release_msg: dict[str, Any] | None = None
    slow_started = asyncio.Event()

    def handler(msg):
        nonlocal fail_msg, release_msg
        action = msg.get("action")
        req_id = msg.get("requestId")
        if action == "register_jobs":
            return {
                "action": "register_jobs",
                "status": "success",
                "requestId": req_id,
                "jobs": ["out_of_stock", "slow_worker"],
            }
        if action == "job_fail":
            fail_msg = msg
            return {
                "action": "job_fail",
                "status": "success",
                "requestId": req_id,
                "runId": msg["runId"],
            }
        if action == "job_release":
            release_msg = msg
            return {
                "action": "job_release",
                "status": "success",
                "requestId": req_id,
                "runId": msg["runId"],
            }
        return None

    engine = await MockEngine(handler).start()
    try:

        async def fail_fn(_ctx):
            raise NonRetryableError("Out of stock")

        async def slow_fn(_ctx):
            slow_started.set()
            await asyncio.sleep(5)

        non_retry = triggered_step("out_of_stock", fail_fn)
        slow_worker = triggered_step("slow_worker", slow_fn)

        conn = await Threadify.connect(
            engine.url,
            "test-key",
            service_name="order-service",
            steps=[non_retry, slow_worker],
            step_concurrency=4,
        )

        await engine.push(
            {
                "action": "job_run",
                "runId": "run-fail",
                "leaseToken": "tok-f",
                "job": "out_of_stock",
                "version": "1",
                "attempt": 1,
            }
        )
        await engine.push(
            {
                "action": "job_run",
                "runId": "run-slow",
                "leaseToken": "tok-s",
                "job": "slow_worker",
                "version": "1",
                "attempt": 1,
            }
        )

        await _wait_until(lambda: fail_msg is not None, desc="job_fail")
        await asyncio.wait_for(slow_started.wait(), timeout=2.0)

        assert fail_msg is not None
        assert fail_msg["retryable"] is False
        assert fail_msg["error"] == "Out of stock"

        await conn.close(timeout=0.05)
        assert release_msg is not None
        assert release_msg["runId"] == "run-slow"
        assert release_msg["leaseToken"] == "tok-s"
    finally:
        await engine.close()


@pytest.mark.asyncio
async def test_heartbeat_lease_lost_suppresses_complete_and_fails_step():
    hb_count = 0
    complete_or_fail = 0
    step_exc: BaseException | None = None
    done_event = asyncio.Event()

    def handler(msg):
        nonlocal hb_count, complete_or_fail
        action = msg.get("action")
        req_id = msg.get("requestId")
        if action == "register_jobs":
            return {
                "action": "register_jobs",
                "status": "success",
                "requestId": req_id,
                "jobs": ["hb_job"],
            }
        if action == "job_heartbeat":
            hb_count += 1
            return {
                "action": "job_heartbeat",
                "status": "error",
                "code": "lease_lost",
                "requestId": req_id,
                "runId": msg["runId"],
                "message": "lease expired",
            }
        if action in ("job_complete", "job_fail"):
            complete_or_fail += 1
            return {"action": action, "status": "success", "requestId": req_id}
        return None

    engine = await MockEngine(handler).start()
    try:

        async def hb_job_fn(ctx: TriggeredStepContext):
            nonlocal step_exc
            await _wait_until(lambda: ctx.lease_lost, desc="lease_lost flag")
            try:
                await ctx.step("after_loss", lambda: "never")
            except BaseException as exc:
                step_exc = exc
                done_event.set()
                raise

        hb_job = triggered_step("hb_job", hb_job_fn)

        conn = await Threadify.connect(
            engine.url, "test-key", service_name="order-service", steps=[hb_job]
        )
        try:
            await engine.push(
                {
                    "action": "job_run",
                    "runId": "run-hb",
                    "leaseToken": "tok-hb",
                    "job": "hb_job",
                    "heartbeatIntervalMs": 25,
                }
            )
            await asyncio.wait_for(done_event.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            assert hb_count >= 1
            assert isinstance(step_exc, JobLeaseLostError)
            assert complete_or_fail == 0
        finally:
            await conn.close()
    finally:
        await engine.close()


@pytest.mark.asyncio
async def test_validation_conflicts_concurrency_and_factory():
    with pytest.raises(TypeError, match="run"):
        triggered_step("missing_run")
    with pytest.raises(TypeError, match="callable run callback"):
        triggered_step("not_callable", "oops")
    with pytest.raises(TypeError, match="trigger_only"):
        triggered_step("legacy_flag", lambda _ctx: None, trigger_only=True)
    with pytest.raises(TypeError):
        triggered_step("", lambda _ctx: None)
    assert parse_duration_ms(timedelta(seconds=30)) == 30_000
    assert parse_duration_ms("1h30m") == 5_400_000

    j1 = triggered_step("dup_job", lambda _ctx: None)
    j2 = triggered_step("dup_job", lambda _ctx: None)
    with pytest.raises(ValueError, match="Duplicate step name"):
        await Threadify.connect("https://engine.test", "k", steps=[j1, j2])

    # Engine name conflict rejects connect()
    def conflict_handler(msg):
        if msg.get("action") == "register_jobs":
            return {
                "action": "register_jobs",
                "status": "error",
                "code": "job_name_conflict",
                "requestId": msg.get("requestId"),
                "message": 'job "dup_job" is already defined as a hosted job',
            }
        return None

    conflict_engine = await MockEngine(conflict_handler).start()
    try:
        with pytest.raises(ThreadifyError, match="already defined as a hosted job"):
            await Threadify.connect(conflict_engine.url, "k", steps=[j1])
    finally:
        await conflict_engine.close()

    # Concurrency limit releases overflow run immediately + factory forwards jobs
    released: list[str] = []
    started = asyncio.Event()
    unblock = asyncio.Event()

    def conc_handler(msg):
        action = msg.get("action")
        req_id = msg.get("requestId")
        if action == "register_jobs":
            return {
                "action": "register_jobs",
                "status": "success",
                "requestId": req_id,
                "jobs": ["one_at_a_time"],
            }
        if action == "job_release":
            released.append(msg["runId"])
            return {"action": "job_release", "status": "success", "requestId": req_id}
        if action == "job_complete":
            return {"action": "job_complete", "status": "success", "requestId": req_id}
        return None

    engine = await MockEngine(conc_handler).start()
    try:

        async def one_job_fn(_ctx):
            started.set()
            await unblock.wait()

        one_job = triggered_step("one_at_a_time", one_job_fn)

        factory = Threadify.create(
            engine.url,
            "k",
            service_name="svc",
            steps=[one_job],
            step_concurrency=1,
        )
        conn = await factory.connect()
        try:
            await engine.push(
                {"action": "job_run", "runId": "r1", "leaseToken": "t1", "job": "one_at_a_time"}
            )
            await asyncio.wait_for(started.wait(), timeout=2.0)
            await engine.push(
                {"action": "job_run", "runId": "r2", "leaseToken": "t2", "job": "one_at_a_time"}
            )
            await _wait_until(lambda: released == ["r2"], desc="concurrency release")
        finally:
            unblock.set()
            await conn.close()
    finally:
        await engine.close()


def test_app_job_messages_encode_for_grpc():
    messages = [
        {
            "action": "register_jobs",
            "requestId": "req-1",
            "serviceName": "order-service",
            "concurrency": 5,
            "jobs": [
                {
                    "name": "fulfill",
                    "description": "desc",
                    "version": "1",
                    "inputSchema": {"type": "object"},
                    "timeoutMs": 60_000,
                    "retryAttempts": 3,
                    "retryBackoffMs": 1000,
                }
            ],
        },
        {
            "action": "job_heartbeat",
            "requestId": "req-2",
            "runId": "run-1",
            "leaseToken": "tok-1",
        },
        {
            "action": "job_step_load",
            "requestId": "req-3",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "seq": 1,
            "stepName": "reserve",
        },
        {
            "action": "job_step_save",
            "requestId": "req-4",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "seq": 1,
            "stepName": "reserve",
            "result": {"id": "res-1"},
            "context": {"id": "res-1"},
            "refs": {"reservation_id": "res-1"},
            "privateKeys": ["secret"],
            "wrappedResult": False,
            "hasCustomContext": False,
        },
        {
            "action": "job_step_save",
            "requestId": "req-5",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "seq": 2,
            "stepName": "void_step",
            "result": None,
            "context": {"ok": True},
            "wrappedResult": True,
            "hasCustomContext": False,
        },
        {
            "action": "job_complete",
            "requestId": "req-6",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "result": {"ok": True},
        },
        {
            "action": "job_fail",
            "requestId": "req-7",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "error": "boom",
            "retryable": False,
        },
        {
            "action": "job_release",
            "requestId": "req-8",
            "runId": "run-1",
            "leaseToken": "tok-1",
            "reason": "worker shutting down",
        },
    ]

    for msg in messages:
        method, req = grpc_encode_request(msg)
        assert method
        assert req is not None
