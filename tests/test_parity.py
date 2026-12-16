import asyncio
from importlib import import_module

import grpc
import httpx
import pytest

from threadify import Threadify, ThreadifyError, WaitOptions
from threadify.connection import Connection
from threadify.data_retriever import GraphQLClient
from threadify.models import engine_endpoints, reference_query
from threadify.thread import ThreadInstance

from .test_grpc_transport import engine_server


class MockTransport:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.sent = asyncio.Queue()
        self.cancelled = asyncio.Queue()

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self.incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item

    async def send_message(self, value, *, timeout=None):
        await self.sent.put(value)

    def cancel_request(self, request_id):
        self.cancelled.put_nowait(request_id)

    async def close(self):
        await self.incoming.put(None)

    async def reply(self, request, **result):
        await self.incoming.put(
            {
                "status": "success",
                "action": request["action"],
                "requestId": request["requestId"],
                "threadId": request.get("threadId"),
                "stepName": request.get("stepName"),
                **result,
            }
        )


def connected():
    transport = MockTransport()
    conn = Connection(transport, "test-key", "support", "http://unused/graphql")
    thread = ThreadInstance(conn, "thread-1")
    return transport, conn, thread


async def cleanup(transport, conn):
    await transport.close()
    await conn._listener_task
    conn._heartbeat_task.cancel()
    await asyncio.gather(conn._heartbeat_task, return_exceptions=True)


@pytest.mark.parametrize(
    "base,expected",
    [
        (
            "https://example.com/proxy/engine/customer/",
            (
                "https://example.com/proxy/engine/customer",
                "https://example.com/proxy/engine/customer/graphql",
            ),
        ),
        ("http://127.0.0.1:8083", ("http://127.0.0.1:8083", "http://127.0.0.1:8083/graphql")),
    ],
)
def test_engine_url_preserves_prefix(base, expected):
    assert engine_endpoints(base) == expected


@pytest.mark.parametrize(
    "url",
    [
        "ftp://host",
        "relative",
        "http://user:secret@host",
        "https://host?",
        "https://host#",
        "http://host:abc",
        "http://bad host",
    ],
)
def test_invalid_engine_url(url):
    with pytest.raises(ValueError):
        engine_endpoints(url)


def test_ref_map_and_filters():
    result = reference_query({"order_id": "ORD-1001"}, status="active", limit=2)
    assert (result.ref_key, result.ref_value, result.status, result.limit) == (
        "order_id",
        "ORD-1001",
        "active",
        2,
    )
    for refs in [{}, {"a": "b", "c": "d"}, {"a": 12}, {"": "b"}]:
        with pytest.raises(ValueError):
            reference_query(refs)


@pytest.mark.asyncio
async def test_permission_report_and_exact_validation_preserve_times(monkeypatch):
    transport, conn, thread = connected()
    try:
        waiting = asyncio.create_task(thread.can("charge"))
        req = await transport.sent.get()
        assert req["await"] and req["timeoutMs"] == 10000
        # Neither a different request nor an uncorrelated legacy response can grant permission.
        await transport.incoming.put({"action": "can", "status": "success", "decision": "allowed"})
        await transport.reply({**req, "requestId": "wrong"}, decision="allowed")
        await asyncio.sleep(0)
        assert not waiting.done()
        await transport.reply(req, decision="allowed", invocationId=req["invocationId"])
        grant = await waiting
        times = iter(["2020-01-01T00:00:00Z", "2020-01-01T00:00:03Z"])
        monkeypatch.setattr(import_module("threadify.step"), "now_iso", lambda: next(times))

        async def charge():
            async with thread.step("charge", wait_for=True) as ctx:
                ctx.success("charged")
            return ctx.result

        report = asyncio.create_task(charge())
        event = await transport.sent.get()
        assert event["invocationId"] == grant.invocation_id == event["idempotencyKey"]
        assert event["startedAt"] == "2020-01-01T00:00:00Z"
        assert event["finishedAt"] == "2020-01-01T00:00:03Z"
        assert event["waitFor"] is True
        await transport.reply(
            event, stepId="event-1", validation={"decision": "passed", "stepId": "event-1"}
        )
        result = await report
        assert result.step_id == "event-1" and result.validation.decision == "passed"
        assert result.timestamp == event["finishedAt"]
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_concurrent_waits_can_finish_out_of_order():
    transport, conn, thread = connected()
    try:
        first = asyncio.create_task(thread.can("first"))
        second = asyncio.create_task(thread.can("second"))
        req1, req2 = await transport.sent.get(), await transport.sent.get()
        await transport.reply(req2, decision="allowed", invocationId=req2["invocationId"])
        assert (await second).step_name == "second"
        assert not first.done()
        await transport.reply(req1, decision="allowed", invocationId=req1["invocationId"])
        assert (await first).step_name == "first"
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_timeout_cancellation_and_disconnect_clear_waiters():
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.can("blocked", WaitOptions(timeout=0.02)))
        req = await transport.sent.get()
        with pytest.raises(ThreadifyError) as error:
            await pending
        assert error.value.code == "THREADIFY_WAIT_TIMEOUT"
        assert error.value.invocation_id == req["invocationId"]
        assert (await transport.cancelled.get()) == req["requestId"]
        assert transport.sent.empty()
        assert not conn._requests
        pending = asyncio.create_task(thread.can("blocked"))
        req = await transport.sent.get()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert (await transport.cancelled.get()) == req["requestId"]
        assert transport.sent.empty()
        assert not conn._requests
        pending = asyncio.create_task(thread.can("blocked"))
        await transport.sent.get()
        legacy = asyncio.create_task(conn._wait_response(lambda _: False))
        await transport.close()
        for task in (pending, legacy):
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(task, 0.2)
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response,code",
    [
        ({"decision": "pending"}, "THREADIFY_SYNC_WAIT_UNSUPPORTED"),
        ({"decision": "passed", "stepId": "wrong"}, "THREADIFY_INVALID_WAIT_RESPONSE"),
        ({"decision": "violated", "stepId": "event-1"}, "THREADIFY_VALIDATION_VIOLATED"),
        ({"decision": "unvalidated", "stepId": "event-1"}, "THREADIFY_VALIDATION_UNAVAILABLE"),
        ({"decision": "failed", "stepId": "event-1"}, "THREADIFY_STEP_FAILED"),
    ],
)
async def test_validation_rejects_nonfinal_or_wrong_result(response, code):
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.wait_for("charge", step_id="event-1"))
        req = await transport.sent.get()
        await transport.reply(req, **response)
        with pytest.raises(ThreadifyError) as error:
            await pending
        assert error.value.code == code
        assert error.value.step_id == "event-1"
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_wrong_invocation_and_duplicate_report_do_not_grant_success():
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.can("charge"))
        req = await transport.sent.get()
        await transport.reply(req, decision="allowed", invocationId="other")
        with pytest.raises(ThreadifyError, match="different invocation"):
            await pending

        async def charge():
            async with thread.step("charge", wait_for=True):
                pass

        pending = asyncio.create_task(charge())
        req = await transport.sent.get()
        await transport.reply(req, status="error", isDuplicate=True, message="duplicate")
        with pytest.raises(ThreadifyError) as error:
            await pending
        assert error.value.idempotency_key == req["idempotencyKey"]
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_grant_cancel_releases_permission():
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.can("charge"))
        req = await transport.sent.get()
        await transport.reply(req, decision="allowed", invocationId=req["invocationId"])
        grant = await pending
        pending = asyncio.create_task(grant.cancel())
        req = await transport.sent.get()
        assert req["cancel"] is True
        await transport.reply(req, decision="cancelled", invocationId=grant.invocation_id)
        assert (await pending).decision == "cancelled"
        assert "charge" not in thread._invocation_grants
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_can_sends_context_and_cancels_on_can_action():
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.can("issue_refund", context={"amount": 250}))
        req = await transport.sent.get()
        assert req["action"] == "can" and req["context"] == {"amount": 250} and req["await"]
        await transport.reply(req, decision="allowed", invocationId=req["invocationId"])
        grant = await pending
        pending = asyncio.create_task(grant.cancel())
        cancel = await transport.sent.get()
        assert cancel["action"] == "can" and cancel["cancel"] is True
        assert "context" not in cancel
        await transport.reply(cancel, decision="cancelled", invocationId=grant.invocation_id)
        await pending
        with pytest.raises(TypeError):
            await thread.can("issue_refund", context=[1])
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
async def test_wait_for_looks_back_at_latest_report():
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.wait_for("funds_settled"))
        req = await transport.sent.get()
        assert req["action"] == "waitFor" and req["stepName"] == "funds_settled"
        assert "stepId" not in req and "invocationId" not in req and req["await"]
        await transport.reply(req, decision="passed", stepId="event-9", stepName="funds_settled")
        result = await pending
        assert result.step_id == "event-9" and result.decision == "passed"
        assert not thread._invocation_grants
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "decision,code",
    [
        ("violated", "THREADIFY_VALIDATION_VIOLATED"),
        ("failed", "THREADIFY_STEP_FAILED"),
        ("unavailable", "THREADIFY_VALIDATION_UNAVAILABLE"),
    ],
)
async def test_wait_for_rejects_incorrect_latest_step(decision, code):
    transport, conn, thread = connected()
    try:
        pending = asyncio.create_task(thread.wait_for("funds_settled"))
        req = await transport.sent.get()
        await transport.reply(req, decision=decision, stepId="event-3")
        with pytest.raises(ThreadifyError) as error:
            await pending
        assert error.value.code == code
        assert error.value.step_id == "event-3" and error.value.step_name == "funds_settled"
    finally:
        await cleanup(transport, conn)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,code",
    [
        (429, "THREADIFY_ALLOWANCE_EXCEEDED"),
        (503, "THREADIFY_LICENSE_UNAVAILABLE"),
        (401, "THREADIFY_HTTP_ERROR"),
    ],
)
async def test_http_policy_errors_keep_status_and_code(status, code):
    client = GraphQLClient("https://example.com/graphql", "fixture-key")
    await client._client.aclose()
    client._client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(status, text="policy denied"))
    )
    try:
        with pytest.raises(ThreadifyError) as error:
            await client.query("query { threads { id } }")
        assert (error.value.status, error.value.code) == (status, code)
    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "grpc_code,expected_code",
    [
        (grpc.StatusCode.RESOURCE_EXHAUSTED, "grpc_resource_exhausted"),
        (grpc.StatusCode.UNAVAILABLE, "grpc_unavailable"),
        (grpc.StatusCode.UNAUTHENTICATED, "grpc_unauthenticated"),
    ],
)
async def test_grpc_policy_errors_preserve_status_code(grpc_code, expected_code):
    async with engine_server() as (url, engine):
        engine.connect_error = (grpc_code, "policy denied")
        with pytest.raises(grpc.aio.AioRpcError) as connect_err:
            await Threadify.connect(url, "test-api-key")
        assert connect_err.value.code() == grpc_code
        assert connect_err.value.details() == "policy denied"

        engine.connect_error = None
        conn = await Threadify.connect(url, "test-api-key")
        try:

            async def reject(name, fields, context):
                await context.abort(grpc_code, "policy denied")

            engine.respond = reject
            with pytest.raises(ThreadifyError) as rpc_err:
                await conn.thread("order:policy")
            assert rpc_err.value.response["code"] == expected_code
            assert "policy denied" in str(rpc_err.value)
        finally:
            await conn.close()
