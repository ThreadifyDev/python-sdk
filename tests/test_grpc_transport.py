"""Exercise the public SDK against native HTTP/2 gRPC, including cancellation."""

import asyncio
from contextlib import asynccontextmanager

import grpc
import pytest
from google.protobuf import json_format, message_factory

from threadify import Threadify, ThreadifyError
from threadify._generated import sdk_pb2
from threadify.grpc_transport import GRPCTransport
from threadify.models import ConnectOptions


def response(**fields):
    result = sdk_pb2.OperationResponse(status=fields.get("status", "success"))
    json_format.ParseDict(fields, result.data)
    return result


class Engine:
    def __init__(self):
        self.calls = []
        self.events = asyncio.Queue()
        self.wait_started = asyncio.Event()
        self.wait_cancelled = asyncio.Event()
        self.acknowledged = asyncio.Event()
        self.reject_watch = False
        self.connect_error = None
        self.respond = None

    async def authenticate(self, context):
        metadata = dict(context.invocation_metadata())
        if metadata.get("x-threadify-session") != "session-for-this-engine":
            await context.abort(
                grpc.StatusCode.UNAUTHENTICATED,
                "unknown session; route to the Engine that accepted Connect",
            )

    async def unary(self, name, request, context):
        fields = json_format.MessageToDict(request)
        self.calls.append((name, fields, context.time_remaining()))
        if name == "Connect":
            if self.connect_error is not None:
                code, details = self.connect_error
                await context.abort(code, details)
            if fields.get("apiKey") != "test-api-key":
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid API key")
            result = response(action="connect", status="success")
            result.session_id = "session-for-this-engine"
            return result
        await self.authenticate(context)
        if self.respond is not None:
            override = await self.respond(name, fields, context)
            if override is not None:
                return override
        result = {
            "status": "success",
            "requestId": fields.get("requestId") or "server-generated-request-id",
        }
        if name == "StartThread":
            if fields.get("threadKey") == "blocked":
                self.wait_started.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    self.wait_cancelled.set()
                    raise
            result.update(
                action="startThread",
                threadId="thread-123",
                threadKey=fields.get("threadKey"),
                refs=fields.get("refs", {}),
                tags=fields.get("tags", []),
                label=fields.get("label", ""),
                rulebookName=fields.get("rulebookName", ""),
                rulebookId="book-123" if fields.get("rulebookName") else "",
                rulebookVersion=3 if fields.get("rulebookName") else None,
                role=fields.get("role", ""),
            )
        elif name == "RecordThreadEvent":
            result.update(
                action="recordThreadEvent",
                threadId="thread-123",
                threadKey=fields.get("threadKey", ""),
                stepId="event-123",
            )
            if fields.get("waitFor"):
                result["validation"] = {
                    "action": "recordThreadEvent",
                    "status": "success",
                    "decision": "passed",
                    "stepId": "event-123",
                }
        elif name == "AddRefs":
            result.update(action="addRefs", threadId="thread-123")
        elif name == "WaitFor":
            if fields.get("stepName") == "blocked":
                self.wait_started.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    self.wait_cancelled.set()
                    raise
            result.update(action="waitFor", decision="passed", stepId="event-123")
        elif name == "Can":
            result.update(
                action="can",
                decision="cancelled" if fields.get("cancel") else "allowed",
                invocationId=fields.get("invocationId"),
                threadId=fields.get("threadId"),
                stepName=fields.get("stepName"),
            )
        elif name == "InviteParty":
            result.update(
                action="inviteParty",
                threadToken="signed.invite.token",
                role=fields.get("role"),
                accessLevel=fields.get("accessLevel"),
                expiresAt=1800000000,
            )
        elif name == "JoinThread":
            result.update(
                action="joinThread",
                threadId="thread-123",
                accessLevel="observer",
                role=fields.get("role") or "reviewer",
            )
        elif name == "CloseThread":
            result.update(
                action="threadEnd",
                threadStatus=fields.get("status"),
                closedAt="2026-12-12T00:00:00Z",
            )
        elif name == "AcknowledgeNotification":
            self.acknowledged.set()
        elif name == "CloseConnection":
            result["action"] = "closeConnection"
            await self.events.put(None)
        return response(**result)

    async def watch(self, request, context):
        await self.authenticate(context)
        if self.reject_watch:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "wrong Engine instance")
        yield response(action="ready", status="success")
        while True:
            event = await self.events.get()
            if event is None:
                return
            yield event

    def find(self, method):
        return next((call for call in self.calls if call[0] == method), None)


@asynccontextmanager
async def engine_server(prefix=""):
    engine = Engine()
    handlers = {}
    service = sdk_pb2.DESCRIPTOR.services_by_name["ThreadifyService"]
    for method in service.methods:
        request_class = message_factory.GetMessageClass(method.input_type)
        if method.name == "Watch":
            handlers[method.name] = grpc.unary_stream_rpc_method_handler(
                engine.watch,
                request_deserializer=request_class.FromString,
                response_serializer=lambda value: value.SerializeToString(),
            )
        else:

            async def invoke(request, context, name=method.name):
                return await engine.unary(name, request, context)

            handlers[method.name] = grpc.unary_unary_rpc_method_handler(
                invoke,
                request_deserializer=request_class.FromString,
                response_serializer=lambda value: value.SerializeToString(),
            )
    server = grpc.aio.server()
    service_name = (prefix.strip("/") + "/" if prefix else "") + "threadify.v1.ThreadifyService"
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(service_name, handlers),))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"http://127.0.0.1:{port}{prefix}", engine
    finally:
        await server.stop(None)


async def test_grpc_public_sdk_typed_operations_and_proxy_prefix():
    async with engine_server("/proxy/customer") as (url, engine):
        conn = await Threadify.connect(url, "test-api-key", service_name="orders")
        try:
            thread = await conn.thread("order:123", {"refs": {"customer": "42"}, "tags": ["test"]})
            assert thread.thread_id == "thread-123"
            async with thread.step("paid") as ctx:
                ctx.add_context({"amount": 42})
            assert ctx.result.step_id == "event-123"
            assert engine.find("RecordThreadEvent")[1]["context"]["amount"] == "42"
            assert conn._graphql_url == url + "/graphql"
            await thread.add_refs({"receipt": "r-1"})
        finally:
            close_started = asyncio.get_running_loop().time()
            await conn.close()
            assert asyncio.get_running_loop().time() - close_started < 1
        assert engine.find("CloseConnection") is not None


async def test_grpc_cancelled_wait_cancels_rpc_without_closing_session():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            thread = await conn.thread("order:123")
            pending = asyncio.create_task(thread.wait_for("blocked"))
            await asyncio.wait_for(engine.wait_started.wait(), 1)
            other = await conn.thread("order:other")
            assert other.thread_key == "order:other"
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await asyncio.wait_for(engine.wait_cancelled.wait(), 1)
            assert conn.is_connected
        finally:
            await conn.close()


async def test_grpc_ordinary_rpc_uses_callers_timeout():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            await conn._request({"action": "thread", "threadKey": "long-operation"}, timeout=30)
            assert 25 < engine.find("StartThread")[2] <= 31
        finally:
            await conn.close()


async def test_grpc_cancelled_ordinary_request_cancels_rpc():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            pending = asyncio.create_task(conn.thread("blocked"))
            await asyncio.wait_for(engine.wait_started.wait(), 1)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await asyncio.wait_for(engine.wait_cancelled.wait(), 1)
            assert conn.is_connected
        finally:
            await conn.close()


async def test_grpc_watch_failure_closes_channel_without_reconnect():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            await engine.events.put(None)
            await asyncio.wait_for(conn._closed_event.wait(), 1)
            await conn._transport._channel_close
            assert conn._transport._channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN
            assert sum(call[0] == "Connect" for call in engine.calls) == 1
        finally:
            await conn.close()


async def test_grpc_notifications_have_separate_unary_acknowledgements():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            received = asyncio.get_running_loop().create_future()
            conn.subscribe(
                "step.success", "paid", lambda notification: received.set_result(notification)
            )
            await engine.events.put(
                response(
                    action="notification",
                    ackToken="receipt-secret",
                    notification={
                        "notificationId": "n-1",
                        "threadId": "thread-123",
                        "stepName": "paid",
                        "source": "execution",
                        "notificationType": "step.success",
                        "stepStatus": "success",
                    },
                )
            )
            notification = await asyncio.wait_for(received, 1)
            notification.ack()
            await asyncio.wait_for(engine.acknowledged.wait(), 1)
            fields = engine.find("AcknowledgeNotification")[1]
            assert fields["notification_id"] == "n-1"
            assert fields["ack_token"] == "receipt-secret"
        finally:
            await conn.close()


async def test_grpc_rejected_credentials_do_not_fallback_or_replay():
    async with engine_server() as (url, engine):
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await Threadify.connect(url, "wrong-key")
        assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED
        assert len(engine.calls) == 1
        assert engine.calls[0][0] == "Connect"


async def test_grpc_connect_waits_for_watch_authentication():
    async with engine_server() as (url, engine):
        engine.reject_watch = True
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await Threadify.connect(url, "test-api-key")
        assert error.value.code() == grpc.StatusCode.UNAVAILABLE


async def test_grpc_unknown_session_fails_without_reauthentication():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key")
        try:
            conn._transport._session_id = "wrong-instance-session"
            with pytest.raises(ThreadifyError) as error:
                await conn.thread("order:123")
            assert error.value.response["code"] == "grpc_unauthenticated"
            assert sum(call[0] == "Connect" for call in engine.calls) == 1
        finally:
            await conn.close()


async def test_grpc_factory_and_options_validate_before_dial():
    async with engine_server() as (url, _):
        factory = Threadify.create(url, "test-api-key", options=ConnectOptions())
        conn = await factory.connect()
        assert isinstance(conn._transport, GRPCTransport)
        await conn.close()
    with pytest.raises(TypeError):
        await Threadify.connect("http://localhost", "key", transport="websocket")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        Threadify.create("http://localhost", "key", transport="websocket")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        ConnectOptions(transport="websocket")  # type: ignore[call-arg]
