"""Native gRPC transport for the existing Python SDK object API.

Each command maps to its own typed protobuf RPC. Notifications arrive on Watch;
acknowledgements are independent unary calls. No failed operation is replayed.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any
from urllib.parse import urlsplit

import grpc
from google.protobuf import json_format, message_factory

from threadify._generated import sdk_pb2
from threadify.models import engine_endpoints

_SERVICE = "threadify.v1.ThreadifyService"
_METHODS = {
    "connect": "Connect",
    "closeConnection": "CloseConnection",
    "heartbeat": "Heartbeat",
    "renewBrowserToken": "RenewBrowserToken",
    "thread": "StartThread",
    "startThread": "StartThread",
    "recordThreadEvent": "RecordThreadEvent",
    "can": "Can",
    "waitFor": "WaitFor",
    "addRefs": "AddRefs",
    "closeThread": "CloseThread",
    "threadEnd": "CloseThread",
    "inviteParty": "InviteParty",
    "joinThread": "JoinThread",
    "subscribe": "Subscribe",
    "unsubscribe": "Unsubscribe",
    "ack_notification": "AcknowledgeNotification",
    "register_jobs": "RegisterJobs",
    "job_heartbeat": "JobHeartbeat",
    "job_step_load": "JobStepLoad",
    "job_step_save": "JobStepSave",
    "job_complete": "JobComplete",
    "job_fail": "JobFail",
    "job_release": "JobRelease",
}


def _request(message: dict[str, Any]):
    action = message.get("action")
    method = _METHODS.get(action)
    if method is None:
        raise ValueError(f"Unsupported gRPC operation: {action!r}")
    descriptor = sdk_pb2.DESCRIPTOR.services_by_name["ThreadifyService"].methods_by_name[method]
    request = message_factory.GetMessageClass(descriptor.input_type)()
    # Strict conversion catches missing schema coverage instead of silently
    # dropping SDK options. Dynamic application context remains Struct/Value.
    fields = {k: v for k, v in message.items() if k != "action"}
    if method == "AcknowledgeNotification" and "ackToken" in fields:
        fields["ack_token"] = fields.pop("ackToken")
    json_format.ParseDict(fields, request)
    return method, request


def _response(response, action: str = "", request_id: str = "") -> dict[str, Any]:
    result = json_format.MessageToDict(response.data)
    result.setdefault("action", action)
    if response.status:
        result["status"] = response.status
    if response.code:
        result["code"] = response.code
    if response.message:
        result["message"] = response.message
    if response.session_id:
        result["sessionId"] = response.session_id
    if request_id:
        result["requestId"] = request_id
    else:
        # Internal server correlation IDs do not belong to the SDK's pending
        # request registry; legacy calls still wait for their action response.
        result.pop("requestId", None)
    return result


class GRPCTransport:
    """One native channel and one Engine session, with bounded delivery buffering."""

    def __init__(self, engine_url: str, *, connect_timeout: float = 10.0):
        engine_endpoints(engine_url)
        endpoint = urlsplit(engine_url.strip())
        host = endpoint.hostname
        if ":" in host:
            host = f"[{host}]"
        target = f"{host}:{endpoint.port or (443 if endpoint.scheme == 'https' else 80)}"
        options = (
            ("grpc.enable_retries", 0),
            ("grpc.max_receive_message_length", 2 * 1024 * 1024),
            ("grpc.max_send_message_length", 2 * 1024 * 1024),
        )
        if endpoint.scheme == "https":
            self._channel = grpc.aio.secure_channel(
                target, grpc.ssl_channel_credentials(), options=options
            )
        else:
            # Only an explicit http:// Engine URL enables a plaintext channel.
            self._channel = grpc.aio.insecure_channel(target, options=options)
        self._prefix = endpoint.path.rstrip("/")
        self._connect_timeout = connect_timeout
        self._session_id = ""
        self._queue: asyncio.Queue[dict[str, Any] | BaseException] = asyncio.Queue(maxsize=256)
        self._pending: dict[str, Any] = {}
        self._tasks: set[asyncio.Task] = set()
        self._watch_call = None
        self._watch_task: asyncio.Task | None = None
        self._channel_close: asyncio.Task | None = None
        self._closed = False
        self._closing = False
        self._error: BaseException | None = None

    def _path(self, method: str) -> str:
        return f"{self._prefix}/{_SERVICE}/{method}"

    def _metadata(self):
        return (("x-threadify-session", self._session_id),) if self._session_id else ()

    async def send(self, raw: str) -> None:
        """Compatibility with the internal WebSocket-shaped connection API."""
        await self.send_message(json.loads(raw))

    async def send_message(self, message: dict[str, Any], *, timeout: float | None = None) -> None:
        if self._closed:
            raise ConnectionError("gRPC connection is closed") from self._error
        if message.get("action") == "cancelWait":
            self.cancel_request(message.get("targetRequestId", ""))
            return
        method, request = _request(message)
        if method == "CloseConnection":
            self._closing = True
        if method != "Connect" and not self._session_id:
            raise ConnectionError("gRPC session is not connected")
        request_id = message.get("requestId", "")
        if request_id and request_id in self._pending:
            raise ValueError("Duplicate gRPC request ID")
        if timeout is None:
            timeout = self._connect_timeout if method == "Connect" else 10.0
            if message.get("timeoutMs"):
                timeout = max(0.001, message["timeoutMs"] / 1000)
        operation = self._channel.unary_unary(
            self._path(method),
            request_serializer=lambda value: value.SerializeToString(),
            response_deserializer=sdk_pb2.OperationResponse.FromString,
        )
        call = operation(request, metadata=self._metadata(), timeout=timeout)
        if request_id:
            self._pending[request_id] = call
        if method == "Connect":
            try:
                response = await call
                result = _response(response, "connect", request_id)
                if result.get("status") == "success":
                    self._session_id = result.get("sessionId", "")
                    if not self._session_id:
                        raise ConnectionError("Engine returned no gRPC session ID")
                    await self._start_watch()
                self._enqueue(result)
                if self._watch_call is not None:
                    self._watch_task = asyncio.create_task(self._watch())
            except BaseException:
                call.cancel()
                raise
            finally:
                self._pending.pop(request_id, None)
            return

        task = asyncio.create_task(self._finish(call, message))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _finish(self, call, message: dict[str, Any]) -> None:
        request_id = message.get("requestId", "")
        try:
            response = await call
            self._enqueue(_response(response, message.get("action", ""), request_id))
        except asyncio.CancelledError:
            call.cancel()
        except grpc.aio.AioRpcError as exc:
            if not self._closed:
                self._enqueue(
                    {
                        "action": message.get("action", ""),
                        "status": "error",
                        "code": "grpc_" + exc.code().name.lower(),
                        "message": exc.details(),
                        **({"requestId": request_id} if request_id else {}),
                    }
                )
        except Exception as exc:
            self._fail(exc)
        finally:
            self._pending.pop(request_id, None)

    async def _start_watch(self) -> None:
        operation = self._channel.unary_stream(
            self._path("Watch"),
            request_serializer=lambda value: value.SerializeToString(),
            response_deserializer=sdk_pb2.OperationResponse.FromString,
        )
        self._watch_call = operation(sdk_pb2.EmptyRequest(), metadata=self._metadata())
        try:
            first = await asyncio.wait_for(self._watch_call.read(), self._connect_timeout)
            if first is grpc.aio.EOF:
                raise ConnectionError("Engine closed gRPC Watch before it became ready")
            ready = _response(first)
            if ready.get("action") != "ready" or ready.get("status") != "success":
                raise ConnectionError("Engine did not acknowledge the gRPC delivery stream")
        except BaseException:
            self._watch_call.cancel()
            raise

    async def _watch(self) -> None:
        try:
            while True:
                response = await self._watch_call.read()
                if response is grpc.aio.EOF:
                    if not self._closing:
                        self._fail(
                            ConnectionError("gRPC delivery stream ended; reconnect explicitly")
                        )
                    return
                self._enqueue(_response(response))
        except asyncio.CancelledError:
            self._watch_call.cancel()
        except Exception as exc:
            if not self._closing:
                self._fail(exc)

    def cancel_request(self, request_id: str) -> None:
        """Cancel the actual unary call, leaving other calls and Watch active."""
        call = self._pending.get(request_id)
        if call is not None:
            call.cancel()

    def _enqueue(self, value: dict[str, Any]) -> None:
        if self._closed:
            return
        try:
            self._queue.put_nowait(value)
        except asyncio.QueueFull:
            self._fail(ConnectionError("gRPC receive buffer is full; connection closed"))

    def _fail(self, error: BaseException) -> None:
        if self._closed:
            return
        self._error = error
        self._closed = True
        for call in self._pending.values():
            call.cancel()
        if self._watch_call is not None:
            self._watch_call.cancel()
        self._channel_close = asyncio.create_task(self._channel.close())
        # Wake a blocked receiver without dropping an accepted message. If the
        # queue is full, recv observes _closed after draining the queued values.
        with contextlib.suppress(asyncio.QueueFull):
            self._queue.put_nowait(error)

    async def recv(self) -> dict[str, Any]:
        if self._closed and self._queue.empty():
            raise ConnectionError("gRPC connection is closed") from self._error
        value = await self._queue.get()
        if isinstance(value, BaseException):
            raise ConnectionError(
                "gRPC connection failed; operation outcome may be unknown"
            ) from value
        return value

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.recv()

    async def close(self) -> None:
        self._closing = True
        self._closed = True
        for call in self._pending.values():
            call.cancel()
        for task in self._tasks:
            task.cancel()
        if self._watch_call is not None:
            self._watch_call.cancel()
        if self._watch_task is not None:
            self._watch_task.cancel()
        pending = list(self._tasks)
        if self._watch_task is not None:
            pending.append(self._watch_task)
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if self._channel_close is None:
            self._channel_close = asyncio.create_task(self._channel.close())
        await self._channel_close
        with contextlib.suppress(asyncio.QueueFull):
            self._queue.put_nowait(ConnectionError("gRPC connection closed"))
