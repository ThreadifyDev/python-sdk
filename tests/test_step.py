"""Scoped lifecycle, including timing, reporting failures, and operation cancellation."""

import asyncio
import json
from importlib import import_module
from unittest.mock import AsyncMock, Mock

import pytest

import threadify
from threadify import Connection, StepContext, ThreadifyError, ThreadInstance
from threadify.step import _fnv1a_32

from .test_record import Engine


@pytest.fixture
async def session():
    transport = Engine(lambda req: {"threadId": "t1", "stepId": "s1"})
    conn = Connection(transport, "key", "orders", "http://unused/graphql")
    try:
        yield transport, conn, ThreadInstance(conn, "t1")
    finally:
        await conn.close()


async def test_manual_and_record_apis_are_removed(session):
    transport, conn, thread = session
    assert not hasattr(threadify, "ThreadStep")
    assert not hasattr(conn, "record")
    for scope in [thread.step("pay"), conn.step("k", "pay")]:
        for old in ("add_context", "success", "failed", "error", "stop"):
            assert not hasattr(scope, old)
    assert not transport.sent


async def test_scoped_step_sends_one_completed_event_on_early_return(session, monkeypatch):
    transport, _, thread = session
    clock = Mock(side_effect=["2026-01-01T00:00:00Z", "2026-01-01T00:00:04Z"])
    monkeypatch.setattr(import_module("threadify.step"), "now_iso", clock)
    scope = thread.step("charge")
    entered = []
    clock.assert_not_called()

    async def charge():
        async with scope as ctx:
            entered.append(ctx)
            assert isinstance(ctx, StepContext)
            assert ctx.result is None and ctx.status == "in_progress"
            ctx.add_context({"amount": 12, "flag": False})
            ctx.add_context({"flag": True})
            ctx.success({"message": "charged", "extra": [2, 3]})
            snapshot = ctx.context
            snapshot["flag"] = "ignored"
            await asyncio.sleep(0)
            assert not transport.sent
            return "private-value"

    assert await charge() == "private-value"
    assert transport.actions() == ["recordThreadEvent"]
    event = transport.sent[0]
    assert event["threadId"] == "t1" and "threadKey" not in event
    assert event["stepName"] == "charge" and event["serviceName"] == "orders"
    assert event["startedAt"] == "2026-01-01T00:00:00Z"
    assert event["finishedAt"] == "2026-01-01T00:00:04Z"
    assert event["context"] == {"amount": "12", "flag": "True"}
    assert event["threadify_metadata"] == {"message": "charged", "extra": [2, 3]}
    assert "private-value" not in json.dumps(event)
    assert event["status"] == "success"
    ctx = entered[0]
    assert ctx.status == ctx.result.status == "success"
    assert ctx.result.timestamp == event["finishedAt"]
    assert ctx.result.step_id == "s1"
    for mutate in (lambda: ctx.add_context({}), ctx.success, lambda: ctx.idempotency_key("k")):
        with pytest.raises(RuntimeError, match="exited"):
            mutate()
    with pytest.raises(RuntimeError, match="exited"):
        async with ctx.step("late"):
            pytest.fail("late child executed")


@pytest.mark.parametrize("target", ["order:123", {"thread_id": "t1"}, None])
@pytest.mark.parametrize("outcome", ["auto", "success", "failed", "error"])
async def test_scoped_outcomes_are_local_until_exit(session, target, outcome):
    transport, conn, thread = session
    async with conn.step(target, "charge") if target else thread.step("charge") as ctx:
        if outcome != "auto":
            getattr(ctx, outcome)("details")
        ctx.add_context({"late": 42})
        assert not transport.sent
    [event] = transport.sent
    assert event["context"] == {"late": "42"}
    if outcome == "auto":
        assert event["status"] == ctx.result.status == "success"
        assert "threadify_metadata" not in event
    else:
        assert event["status"] == ctx.result.status == outcome
        assert event["threadify_metadata"] == {"message": "details"}


@pytest.mark.parametrize("mark", ["success", "failed", "error", None])
async def test_escaping_exception_takes_priority_without_leaking_data(session, mark):
    transport, conn, _ = session
    original = LookupError("secret-card-data")
    with pytest.raises(LookupError) as caught:
        async with conn.step("order:123", "charge") as ctx:
            if mark:
                getattr(ctx, mark)("chosen")
            raise original
    assert caught.value is original
    [event] = transport.sent
    assert event["status"] == ctx.result.status == "error"
    expected = "chosen" if mark in ("failed", "error") else "Operation errored"
    assert event["threadify_metadata"] == {"message": expected}
    assert "secret-card-data" not in json.dumps(event)


async def test_cancelled_task_reports_once_and_stays_cancelled(session):
    transport, _, thread = session
    started = asyncio.Event()

    async def operation():
        async with thread.step("slow"):
            started.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(operation())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()
    [report] = transport.sent
    assert report["status"] == "error"


async def test_reporting_failure_cannot_reclassify_work_or_mask_its_exception(session):
    transport, conn, _ = session
    transport.respond = lambda q: {"status": "error", "message": "cannot write"}
    with pytest.raises(ThreadifyError) as report_err:
        async with conn.step("k", "sent") as ctx:
            ctx.idempotency_key("stable")
    assert ctx.result is None
    assert report_err.value is ctx.report_error
    assert report_err.value.idempotency_key == "stable"
    assert [q["status"] for q in transport.sent] == ["success"]
    operation_error = ValueError("operation failed")
    with pytest.raises(ValueError) as caught:
        async with conn.step("k", "error") as ctx:
            raise operation_error
    assert caught.value is operation_error
    assert isinstance(ctx.report_error, ThreadifyError)
    assert [q["status"] for q in transport.sent] == ["success", "error"]


async def test_substeps_are_batched_and_do_not_decide_parent_status(session):
    transport, conn, _ = session
    async with conn.step("k", "payment") as ctx:
        async with ctx.step("verify") as child:
            child.add_context({"checked": 1})
            child.success("ok")
            assert not hasattr(child, "step")
        async with ctx.step("declined") as child:
            child.failed("declined")
        with pytest.raises(ValueError):
            async with ctx.step("retry") as child:
                child.success("not final")
                raise ValueError("secret")
        assert not transport.sent
    [report] = transport.sent
    assert report["status"] == "success"
    first, second, third = report["subSteps"]
    assert first["status"] == "success"
    assert first["payload"]["context"] == {"checked": "1"}
    assert first["payload"]["message"] == "ok"
    assert second["status"] == third["status"] == "failed"
    assert second["payload"]["message"] == "declined"
    assert third["payload"]["message"] == "Operation errored"
    assert "secret" not in json.dumps(report)
    for item in report["subSteps"]:
        assert item["name"] and item["recordedAt"]
        assert item["payload"]["duration"] >= 0


async def test_uncaught_child_failure_propagates_to_parent(session):
    transport, _, thread = session
    original = ValueError("hidden")
    with pytest.raises(ValueError) as caught:
        async with thread.step("pay") as ctx:
            async with ctx.step("verify") as child:
                child.failed("rejected")
                raise original
    assert caught.value is original
    [report] = transport.sent
    assert report["status"] == "error"
    [child] = report["subSteps"]
    assert child["status"] == "failed"
    assert child["payload"]["message"] == "rejected"


async def test_step_and_child_validation(session):
    transport, _, thread = session
    for name in (None, 42, "", " "):
        with pytest.raises(ValueError, match="step_name"):
            async with thread.step(name):
                pytest.fail("invalid step started")
    assert not transport.sent
    async with thread.step("test") as ctx:
        with pytest.raises(ValueError, match="step_name"):
            async with ctx.step(""):
                pytest.fail("invalid child started")
        with pytest.raises(ValueError, match="sub-step status"):
            ctx.sub_step("child", status="unknown")
        with pytest.raises(TypeError, match="context"):
            ctx.add_context("wrong")
        with pytest.raises(TypeError, match="message"):
            ctx.success(42)
        for key in (None, 42, "", " "):
            with pytest.raises(ValueError, match="idempotency key"):
                ctx.idempotency_key(key)
        assert not transport.sent
    assert len(transport.sent) == 1


async def test_deduplication_respects_sorted_context_and_manual_key(session):
    _, _, thread = session

    async def invoke(name, data, key=None):
        async with thread.step(name) as ctx:
            ctx.add_context(data)
            if key:
                ctx.idempotency_key(key)
        return ctx.result.idempotency_key

    first = await invoke("charge", {"a": 1, "b": 2})
    assert len(first) == 8
    assert first == await invoke("charge", {"b": 2, "a": 1})
    assert first != await invoke("charge", {"b": 2, "a": 2})
    assert first != await invoke("reserve", {"b": 2, "a": 1})
    assert "my-key" == await invoke("charge", {}, "my-key")
    assert _fnv1a_32(b"") == 0x811C9DC5


async def test_grant_reserved_on_entry_only_after_validating_scope(session):
    transport, _, thread = session
    transport.respond = lambda q: {"decision": "allowed", "invocationId": q.get("invocationId")}
    grant = await thread.can("pay")
    with pytest.raises(ValueError):
        async with thread.step("pay", timeout=0):
            pytest.fail("invalid scope entered")
    assert thread._invocation_grants["pay"] is grant
    async with thread.step("pay") as first:
        assert "pay" not in thread._invocation_grants
        first.add_context({"first": True})
        async with thread.step("pay") as second:
            second.add_context({"second": True})
    permission, ungranted, granted = transport.sent
    assert permission["action"] == "can"
    assert "invocationId" not in ungranted
    assert granted["invocationId"] == granted["idempotencyKey"] == grant.invocation_id


async def test_same_name_concurrent_steps_do_not_mix_context_or_results(session):
    first_entered = asyncio.Event()
    second_entered = asyncio.Event()

    async def report(event, timeout):
        value = event["context"]["value"]
        if value == "1":
            first_entered.set()
            await second_entered.wait()
        else:
            second_entered.set()
        return {"stepId": value}

    _, conn, thread = session
    conn._request = AsyncMock(side_effect=report)

    async def pay(value):
        async with thread.step("pay") as ctx:
            ctx.add_context({"value": value})
        return ctx.result.step_id

    first = asyncio.create_task(pay(1))
    await first_entered.wait()
    assert await pay(2) == "2"
    assert await first == "1"


@pytest.mark.parametrize("target", [" order:one ", {"thread_id": "t1"}])
async def test_connection_scope_reserves_known_grant_on_entry_without_resolving_again(
    session, target
):
    transport, conn, _ = session

    def reply(q):
        if q["action"] == "can":
            return {"decision": "allowed", "invocationId": q["invocationId"]}
        return {"threadId": "t1", "threadKey": q.get("threadKey"), "stepId": "s"}

    transport.respond = reply
    scope = conn.step(target, "pay")
    handle = await conn.thread("order:one")
    grant = await handle.can("pay")
    async with scope:
        assert "pay" not in handle._invocation_grants
        assert transport.actions() == ["thread", "can"]
    assert transport.actions() == ["thread", "can", "recordThreadEvent"]
    event = transport.sent[-1]
    assert event["invocationId"] == event["idempotencyKey"] == grant.invocation_id
    if isinstance(target, dict):
        assert event["threadId"] == "t1" and "threadKey" not in event
    else:
        assert event["threadKey"] == "order:one" and "threadId" not in event
    async with conn.step(target, "pay"):
        pass
    assert "invocationId" not in transport.sent[-1]


async def test_keyed_scope_ignores_matching_key_from_another_team(session):
    transport, conn, _ = session

    def reply(q):
        if q["action"] == "can":
            return {"decision": "allowed", "invocationId": q["invocationId"]}
        return {
            "threadId": "peer" if q["action"] == "joinThread" else "ours",
            "threadKey": "shared",
        }

    transport.respond = reply
    ours = await conn.thread("shared")
    peer = await conn.join(token="invite")
    grant = await ours.can("pay")
    other = await peer.can("pay")
    async with conn.step("shared", "pay"):
        pass
    assert transport.sent[-1]["invocationId"] == grant.invocation_id
    assert peer._invocation_grants["pay"] is other
    peer._cleanup()
    assert conn._thread_ids_by_key["shared"] == "ours"
    ours._cleanup()
    assert "shared" not in conn._thread_ids_by_key


@pytest.mark.parametrize("by_key", [True, False])
async def test_close_waits_for_open_scope_before_first_send(session, by_key):
    transport, conn, thread = session
    async with conn.step("order:one", "pay") if by_key else thread.step("pay") as ctx:
        closing = asyncio.create_task(conn.close(timeout=1))
        # Let close reach its idle check while the step has yet to send anything.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not transport.sent and not closing.done()
        ctx.success("paid")
    await closing
    assert ctx.result.step_id == "s1"
    assert transport.actions() == ["recordThreadEvent", "closeConnection"]
    assert conn._in_flight == 0


async def test_close_timeout_does_not_cancel_user_code_or_replay_step(session):
    transport, conn, _ = session
    with pytest.raises(ConnectionError):
        async with conn.step("order:one", "pay") as ctx:
            await asyncio.wait_for(conn.close(timeout=0.01), 1)
            ctx.success("paid")
    assert isinstance(ctx.report_error, ConnectionError)
    assert conn._in_flight == 0
    assert transport.actions() == ["closeConnection"]
