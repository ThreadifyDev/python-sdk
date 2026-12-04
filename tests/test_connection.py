import asyncio
from unittest.mock import AsyncMock

import pytest

from threadify.connection import (
    Connection,
    _build_event_types,
    _merge_unique,
    _parse_event,
)


def _make_mock_ws():
    """Create a mock WebSocket object."""
    ws = AsyncMock()
    ws.send = AsyncMock()
    ws.close = AsyncMock()
    # Mock async iteration (empty by default).
    ws.__aiter__.return_value = []
    return ws


def _make_connection():
    """Create a Connection with mocked WebSocket (listener/heartbeat disabled)."""
    ws = _make_mock_ws()
    conn = Connection.__new__(Connection)
    # Call __init__ to set all fields, then override tasks so they don't run.
    conn.__init__(ws, "test-key", "test-service", "https://example.com/graphql", debug=False, max_in_flight=10)
    # Cancel the actual tasks before replacing their handles. Otherwise the
    # listener can close the connection while response-queue tests are running.
    conn._listener_task.cancel()
    conn._heartbeat_task.cancel()
    loop = asyncio.get_event_loop()
    conn._listener_task = loop.create_future()
    conn._listener_task.set_result(None)
    conn._heartbeat_task = loop.create_future()
    conn._heartbeat_task.set_result(None)
    return conn


class TestParseEvent:
    @pytest.mark.parametrize(
        "event,expected_source,expected_type",
        [
            ("step.success", "step", "success"),
            ("step.failed", "step", "failed"),
            ("rule.violated", "rule", "violated"),
            ("rule.passed", "rule", "passed"),
            ("step.*", "step", "*"),
            ("rule.*", "rule", "*"),
            ("*", "*", "*"),
        ],
    )
    def test_parse(self, event, expected_source, expected_type):
        source, etype = _parse_event(event)
        assert source == expected_source
        assert etype == expected_type

    def test_unsupported_source_is_rejected(self):
        with pytest.raises(ValueError, match="Unsupported notification source"):
            _parse_event("unsupported.success")


class TestBuildEventTypes:
    def test_wildcard_all(self):
        result = _build_event_types("*", "*")
        assert set(result) == {
            "step.success",
            "step.failed",
            "rule.passed",
            "rule.violated",
        }

    def test_step_wildcard(self):
        result = _build_event_types("step", "*")
        assert set(result) == {"step.success", "step.failed"}

    def test_rule_wildcard(self):
        result = _build_event_types("rule", "*")
        assert set(result) == {"rule.passed", "rule.violated"}

    def test_specific(self):
        result = _build_event_types("step", "success")
        assert result == ["step.success"]


class TestMergeUnique:
    def test_no_overlap(self):
        result = _merge_unique(["a", "b"], ["c", "d"])
        assert len(result) == 4

    def test_full_overlap(self):
        result = _merge_unique(["a", "b"], ["a", "b"])
        assert len(result) == 2

    def test_partial_overlap(self):
        result = _merge_unique(["a", "b"], ["b", "c"])
        assert len(result) == 3

    def test_empty(self):
        result = _merge_unique([], [])
        assert len(result) == 0


class TestConnectionProperties:
    @pytest.mark.asyncio
    async def test_service_name(self):
        conn = _make_connection()
        assert conn.service_name == "test-service"

    @pytest.mark.asyncio
    async def test_is_connected(self):
        conn = _make_connection()
        assert conn.is_connected is True


class TestWaitResponse:
    def test_skips_unmatched_responses_without_spinning(self):
        async def scenario():
            conn = _make_connection()
            heartbeat = {"action": "heartbeat", "status": "success"}
            joined = {
                "action": "joinThread",
                "status": "success",
                "threadId": "thread-123",
            }
            conn._recv_queue.put_nowait(heartbeat)
            conn._recv_queue.put_nowait(joined)

            result = await conn._wait_response(
                lambda message: message.get("action") == "joinThread",
                timeout=0.1,
            )

            assert result == joined
            assert conn._recv_queue.get_nowait() == heartbeat

        asyncio.run(scenario())

    def test_serializes_concurrent_waiters_and_preserves_other_response(self):
        async def scenario():
            conn = _make_connection()
            join_waiter = asyncio.create_task(
                conn._wait_response(
                    lambda message: message.get("action") == "joinThread",
                    timeout=0.1,
                )
            )
            start_waiter = asyncio.create_task(
                conn._wait_response(
                    lambda message: message.get("action") == "startThread",
                    timeout=0.1,
                )
            )
            await asyncio.sleep(0)
            conn._recv_queue.put_nowait(
                {"action": "startThread", "status": "success", "threadId": "two"}
            )
            conn._recv_queue.put_nowait(
                {"action": "joinThread", "status": "success", "threadId": "one"}
            )

            joined, started = await asyncio.gather(join_waiter, start_waiter)

            assert joined["threadId"] == "one"
            assert started["threadId"] == "two"

        asyncio.run(scenario())


class TestLegacyStartCompatibility:
    @pytest.mark.asyncio
    async def test_start_with_label_and_optional_contract(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "startThread",
                "status": "success",
                "threadId": "thread-123",
            }
        )

        thread = await conn.start("customer-123", "customer")

        assert thread.thread_id == "thread-123"
        assert thread.role == "test"
        assert thread.refs["label"] == "customer-123"
        assert thread.refs["serviceName"] == "test-service"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["refs"]["label"] == "customer-123"
        assert sent_msg["contractName"] == "customer"
        assert sent_msg["role"] == "test"

    @pytest.mark.asyncio
    async def test_start_with_refs_and_contract(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "startThread",
                "status": "success",
                "threadId": "thread-legacy-123",
            }
        )

        thread = await conn.start(refs={"customer_id": "123"}, contract_name="customer")

        assert thread.thread_id == "thread-legacy-123"
        assert thread.refs["customer_id"] == "123"
        assert thread.refs["serviceName"] == "test-service"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["refs"]["customer_id"] == "123"
        assert "label" not in sent_msg["refs"]
        assert sent_msg["contractName"] == "customer"

    @pytest.mark.asyncio
    async def test_start_without_contract_still_works(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "startThread",
                "status": "success",
                "threadId": "thread-no-contract-123",
            }
        )

        thread = await conn.start("customer-123")

        assert thread.thread_id == "thread-no-contract-123"
        assert thread.refs["label"] == "customer-123"
        assert thread.refs["serviceName"] == "test-service"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["refs"]["label"] == "customer-123"
        assert "contractName" not in sent_msg
        assert "role" not in sent_msg

    @pytest.mark.asyncio
    async def test_start_accepts_keyword_config_options(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "startThread",
                "status": "success",
                "threadId": "thread-options-123",
            }
        )

        thread = await conn.start(
            contract_name="order_processing",
            role="merchant",
            refs={"customer_id": "123"},
            tags=["priority", "external"],
        )

        assert thread.thread_id == "thread-options-123"
        assert thread.role == "merchant"
        assert thread.tags == ["priority", "external"]
        assert thread.refs["customer_id"] == "123"
        assert thread.refs["serviceName"] == "test-service"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["contractName"] == "order_processing"
        assert sent_msg["role"] == "merchant"
        assert sent_msg["refs"]["customer_id"] == "123"
        assert sent_msg["tags"] == ["priority", "external"]


class TestJoin:
    @pytest.mark.asyncio
    async def test_join_with_token_keyword(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "joinThread",
                "status": "success",
                "threadId": "thread-token-123",
                "role": "logistics",
            }
        )

        thread = await conn.join(token="short-token")

        assert thread.thread_id == "thread-token-123"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["threadToken"] == "short-token"
        assert "threadId" not in sent_msg

    @pytest.mark.asyncio
    async def test_join_with_thread_id_and_role_keywords(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "joinThread",
                "status": "success",
                "threadId": "thread-direct-123",
                "role": "logistics",
            }
        )

        thread = await conn.join(thread_id="thread-direct-123", role="logistics")

        assert thread.thread_id == "thread-direct-123"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["threadId"] == "thread-direct-123"
        assert sent_msg["role"] == "logistics"
        assert "threadToken" not in sent_msg

    @pytest.mark.asyncio
    async def test_join_requires_input(self):
        conn = _make_connection()
        with pytest.raises(ValueError, match="provide"):
            await conn.join()

    @pytest.mark.asyncio
    async def test_join_legacy_signature_still_supported(self):
        conn = _make_connection()
        conn._send = AsyncMock()
        conn._wait_response = AsyncMock(
            return_value={
                "action": "joinThread",
                "status": "success",
                "threadId": "legacy-thread-123",
                "role": "operator",
            }
        )

        thread = await conn.join("legacy-thread-123", role="operator")
        assert thread.thread_id == "legacy-thread-123"
        sent_msg = conn._send.call_args.args[0]
        assert sent_msg["threadId"] == "legacy-thread-123"
        assert sent_msg["role"] == "operator"


class TestNotificationHandling:
    @pytest.mark.asyncio
    async def test_subscribe_unsubscribe(self):
        conn = _make_connection()

        called = False

        def handler(n):
            nonlocal called
            called = True

        conn.subscribe("step.success", "order_placed", handler)
        assert "step.success:order_placed" in conn._notification_handlers

        conn.unsubscribe("step.success", "order_placed")
        assert "step.success:order_placed" not in conn._notification_handlers

    @pytest.mark.asyncio
    async def test_subscribe_accepts_rulebook_thread_event_spelling(self):
        conn = _make_connection()
        calls = []

        conn.subscribe("$thread.completed", calls.append)
        assert "thread.completed:global" in conn._notification_handlers

        conn._handle_notification(
            {
                "notificationId": "n-thread-1",
                "threadId": "t-1",
                "stepName": "global",
                "source": "thread",
                "notificationType": "thread.completed",
            },
            "ack-thread-1",
        )
        assert len(calls) == 1

        conn.unsubscribe("$thread.completed")
        assert "thread.completed:global" not in conn._notification_handlers

    @pytest.mark.asyncio
    async def test_subscribe_none_handler(self):
        conn = _make_connection()
        with pytest.raises(ValueError, match="handler"):
            conn.subscribe("step.success", "x", None)
        assert "step.success:x" not in conn._notification_handlers

    @pytest.mark.asyncio
    async def test_deduplication(self):
        conn = _make_connection()

        call_count = 0

        def handler(n):
            nonlocal call_count
            call_count += 1

        conn.subscribe("step.success", "order_placed", handler)

        notif_data = {
            "notificationId": "n-001",
            "threadId": "t-1",
            "stepName": "order_placed",
            "source": "step",
            "notificationType": "step.success",
            "stepStatus": "success",
        }

        conn._handle_notification(notif_data, "ack-1")
        conn._handle_notification(notif_data, "ack-1")

        assert call_count == 1, "Handler should be called once (deduplicated)"

    @pytest.mark.asyncio
    async def test_empty_notification_ignored(self):
        conn = _make_connection()
        conn._handle_notification({}, "")
        conn._handle_notification(None, "")
        # Should not raise.

    @pytest.mark.asyncio
    async def test_handler_exception_caught(self):
        conn = _make_connection()
        conn._debug = True

        def bad_handler(n):
            raise RuntimeError("boom")

        conn.subscribe("step.failed", "broken_step", bad_handler)

        notif_data = {
            "notificationId": "n-err",
            "threadId": "t-1",
            "stepName": "broken_step",
            "source": "step",
            "notificationType": "step.failed",
            "stepStatus": "failed",
        }

        # Should not raise even though handler throws.
        conn._handle_notification(notif_data, "")


class TestConnectionClose:
    @pytest.mark.asyncio
    async def test_close(self):
        conn = _make_connection()
        await conn.close()
        assert conn.is_connected is False
        conn._ws.close.assert_called_once()
