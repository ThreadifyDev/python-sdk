import json
from unittest.mock import AsyncMock

import pytest

from threadify.client import Threadify


class TestThreadifyConnect:
    @pytest.mark.asyncio
    async def test_connect_derives_paths_from_the_engine_url(self, monkeypatch):
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.recv = AsyncMock(return_value=json.dumps({"action": "connect", "status": "success"}))
        ws.close = AsyncMock()

        ws_connect = AsyncMock(return_value=ws)
        monkeypatch.setattr("threadify.client.websockets.connect", ws_connect)

        conn = await Threadify.connect(
            "https://example.com/proxy",
            "test-api-key",
            service_name="test-service",
        )

        ws_connect.assert_awaited_once_with("wss://example.com/proxy/threads")
        sent_msg = json.loads(ws.send.call_args.args[0])
        assert sent_msg["action"] == "connect"
        assert sent_msg["apiKey"] == "test-api-key"
        assert sent_msg["serviceName"] == "test-service"
        assert conn._graphql_url == "https://example.com/proxy/graphql"
        assert conn.is_connected is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("engine_url", ["", "   ", None])
    async def test_connect_requires_an_engine_url(self, monkeypatch, engine_url):
        ws_connect = AsyncMock()
        monkeypatch.setattr("threadify.client.websockets.connect", ws_connect)
        with pytest.raises(ValueError, match="engine_url is required"):
            await Threadify.connect(engine_url, "test-api-key")
        ws_connect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_old_signature_is_rejected_before_connecting(self, monkeypatch):
        ws_connect = AsyncMock()
        monkeypatch.setattr("threadify.client.websockets.connect", ws_connect)
        with pytest.raises(TypeError):
            await Threadify.connect("test-api-key", service_name="svc")  # type: ignore[call-arg]
        with pytest.raises(TypeError):
            await Threadify.connect(  # type: ignore[call-arg]
                "https://example.com", "key", ws_url="wss://example.com/threads"
            )
        ws_connect.assert_not_awaited()


class TestThreadifyFactory:
    def test_create_keeps_the_engine_url(self):
        factory = Threadify.create("https://threadify.example.com", "test-api-key")
        assert factory._engine_url == "https://threadify.example.com"

    def test_create_requires_an_engine_url(self):
        with pytest.raises(ValueError, match="engine_url is required"):
            Threadify.create("", "test-api-key")
