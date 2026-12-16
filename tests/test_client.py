import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from threadify.client import Threadify
from threadify.models import ConnectOptions


class _FakeGRPCTransport:
    def __init__(self, engine_url: str, *, connect_timeout: float = 10.0):
        self.engine_url = engine_url
        self.connect_timeout = connect_timeout
        self.sent: list[dict] = []
        self.incoming: asyncio.Queue[dict | None] = asyncio.Queue()
        self.closed = False

    async def send_message(self, message: dict, *, timeout: float | None = None) -> None:
        self.sent.append(message)
        if message.get("action") == "connect":
            await self.incoming.put({"action": "connect", "status": "success"})
        elif message.get("action") == "closeConnection":
            await self.incoming.put({"action": "closeConnection", "status": "success"})

    async def recv(self) -> dict:
        item = await self.incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item

    def cancel_request(self, request_id: str) -> None:
        pass

    def __aiter__(self):
        return self

    async def __anext__(self) -> dict:
        return await self.recv()

    async def close(self) -> None:
        self.closed = True
        await self.incoming.put(None)


class TestThreadifyConnect:
    @pytest.mark.asyncio
    async def test_connect_derives_paths_from_the_engine_url(self, monkeypatch):
        created: list[_FakeGRPCTransport] = []

        def make_transport(engine_url: str, *, connect_timeout: float = 10.0):
            transport = _FakeGRPCTransport(engine_url, connect_timeout=connect_timeout)
            created.append(transport)
            return transport

        monkeypatch.setattr("threadify.client.GRPCTransport", make_transport)

        conn = await Threadify.connect(
            "https://example.com/proxy/",
            "test-api-key",
            service_name="test-service",
        )
        try:
            assert len(created) == 1
            transport = created[0]
            assert transport.engine_url == "https://example.com/proxy"
            assert transport.sent[0]["action"] == "connect"
            assert transport.sent[0]["apiKey"] == "test-api-key"
            assert transport.sent[0]["serviceName"] == "test-service"
            assert conn._graphql_url == "https://example.com/proxy/graphql"
            assert conn.is_connected is True
        finally:
            await conn.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("engine_url", ["", "   ", None])
    async def test_connect_requires_an_engine_url(self, monkeypatch, engine_url):
        transport_cls = MagicMock()
        monkeypatch.setattr("threadify.client.GRPCTransport", transport_cls)
        with pytest.raises(ValueError, match="engine_url is required"):
            await Threadify.connect(engine_url, "test-api-key")
        transport_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_old_signature_and_legacy_kwargs_are_rejected_before_connecting(
        self, monkeypatch
    ):
        transport_cls = MagicMock()
        monkeypatch.setattr("threadify.client.GRPCTransport", transport_cls)
        with pytest.raises(TypeError):
            await Threadify.connect("test-api-key", service_name="svc")  # type: ignore[call-arg]
        with pytest.raises(TypeError):
            await Threadify.connect(  # type: ignore[call-arg]
                "https://example.com", "key", ws_url="wss://example.com/legacy"
            )
        with pytest.raises(TypeError):
            await Threadify.connect(  # type: ignore[call-arg]
                "https://example.com", "key", transport="websocket"
            )
        with pytest.raises(TypeError):
            await Threadify.connect(  # type: ignore[call-arg]
                "https://example.com", "key", transport="grpc"
            )
        with pytest.raises(TypeError):
            Threadify.create("https://example.com", "key", transport="websocket")  # type: ignore[call-arg]
        with pytest.raises(TypeError):
            ConnectOptions(transport="grpc")  # type: ignore[call-arg]
        transport_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_connect_closes_transport_on_rejected_handshake(self, monkeypatch):
        transport = AsyncMock()
        transport.send_message = AsyncMock()
        transport.recv = AsyncMock(
            return_value={"action": "connect", "status": "error", "message": "denied"}
        )
        transport.close = AsyncMock()
        monkeypatch.setattr("threadify.client.GRPCTransport", MagicMock(return_value=transport))

        with pytest.raises(ConnectionError, match="denied"):
            await Threadify.connect("https://example.com", "test-api-key")
        transport.close.assert_awaited_once()


class TestThreadifyFactory:
    def test_create_keeps_the_engine_url(self):
        factory = Threadify.create("https://threadify.example.com", "test-api-key")
        assert factory._engine_url == "https://threadify.example.com"

    def test_create_requires_an_engine_url(self):
        with pytest.raises(ValueError, match="engine_url is required"):
            Threadify.create("", "test-api-key")
