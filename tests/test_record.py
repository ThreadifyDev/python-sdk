"""Connection.step() and draining close() through the real request-ID dispatcher."""

import asyncio
import time
import unittest

from threadify import StepThreadOptions, ThreadifyError
from threadify.connection import Connection
from threadify.thread import ThreadInstance


class Engine:
    """Fake transport that answers like the Engine, on a later loop turn."""

    def __init__(self, respond=None):
        self.incoming = asyncio.Queue()
        self.sent = []
        self.cancelled = []
        self.respond = respond or (lambda request: {})

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self.incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item

    async def send_message(self, request, *, timeout=None):
        self.sent.append(request)
        body = self.respond(request)
        if body is None:
            return  # Silent Engine.
        reply = {"status": "success", "action": request["action"], **body}
        if "requestId" in request:
            reply["requestId"] = request["requestId"]
        asyncio.get_running_loop().call_soon(self.incoming.put_nowait, reply)

    def cancel_request(self, request_id):
        self.cancelled.append(request_id)

    async def close(self):
        await self.incoming.put(None)

    def actions(self):
        return [r["action"] for r in self.sent]


class RecordTests(unittest.IsolatedAsyncioTestCase):
    def connect(self, respond=None):
        self.transport = Engine(respond)
        self.conn = Connection(self.transport, "key", "minion-focus", "http://unused/graphql")
        return self.conn

    async def asyncTearDown(self):
        await self.transport.close()
        await asyncio.gather(self.conn._listener_task, return_exceptions=True)
        self.conn._heartbeat_task.cancel()
        await asyncio.gather(self.conn._heartbeat_task, return_exceptions=True)

    async def test_record_sends_thread_key_and_step_in_one_message(self):
        conn = self.connect(
            lambda q: {"threadId": "thread-1", "threadKey": q.get("threadKey"), "stepId": "step-1"}
        )
        async with conn.step(
            " minion-focus:start ",
            "start",
            thread=StepThreadOptions(
                label="minion-focus start",
                rulebook="focus:2",
                role="runner",
                refs={"user": "u1"},
                tags=["cli"],
            ),
        ) as ctx:
            ctx.add_context({"durationMs": 12, "ok": True})
            ctx.success("done")
            self.assertEqual(self.transport.sent, [])
        result = ctx.result
        self.assertEqual(len(self.transport.sent), 1, "no separate thread() round trip")
        q = self.transport.sent[0]
        self.assertEqual(q["action"], "recordThreadEvent")
        self.assertEqual(q["threadKey"], "minion-focus:start")
        self.assertNotIn("threadId", q)
        self.assertEqual(q["stepName"], "start")
        self.assertEqual(q["status"], "success")
        self.assertEqual(q["serviceName"], "minion-focus")
        self.assertEqual(q["context"], {"durationMs": "12", "ok": "True"})
        self.assertEqual(q["threadify_metadata"], {"message": "done"})
        self.assertEqual(
            q["thread"],
            {
                "label": "minion-focus start",
                "rulebookName": "focus:2",
                "role": "runner",
                "refs": {"user": "u1"},
                "tags": ["cli"],
            },
        )
        self.assertTrue(q["requestId"])
        self.assertEqual(result.thread_id, "thread-1")
        self.assertEqual(result.thread_key, "minion-focus:start")
        self.assertEqual(result.step_id, "step-1")
        self.assertFalse(result.duplicate)

    async def test_record_uses_the_same_default_idempotency_key_as_step(self):
        conn = self.connect(lambda q: {"threadId": "t", "stepId": "s"})
        async with conn.step("k", "charge") as ctx:
            ctx.add_context({"orderId": "A1"})
            ctx.failed()
        async with ThreadInstance(conn, "t").step("charge") as ctx:
            ctx.add_context({"orderId": "A1"})
        self.assertEqual(self.transport.sent[0]["idempotencyKey"], ctx.result.idempotency_key)
        self.assertEqual(self.transport.sent[0]["status"], "failed")
        self.assertNotIn("thread", self.transport.sent[0])
        async with conn.step("k", "charge") as ctx:
            ctx.idempotency_key("run-7")
        self.assertEqual(self.transport.sent[2]["idempotencyKey"], "run-7")

    async def test_record_reports_duplicates_without_raising(self):
        conn = self.connect(
            lambda q: {
                "status": "error",
                "message": "Step with this signature already recorded",
                "isDuplicate": True,
                "threadId": "thread-1",
            }
        )
        async with conn.step("k", "charge") as ctx:
            pass
        result = ctx.result
        self.assertTrue(result.duplicate)
        self.assertEqual(result.thread_id, "thread-1")
        self.assertEqual(result.thread_key, "k")

    async def test_record_returns_validation_when_wait_for_is_set(self):
        conn = self.connect(
            lambda q: {
                "threadId": "t",
                "stepId": "e1",
                "validation": {
                    "decision": "passed",
                    "stepId": "e1",
                    "threadId": "t",
                    "stepName": "charge",
                },
            }
        )
        async with conn.step("k", "charge", wait_for=True, timeout=2) as ctx:
            pass
        result = ctx.result
        self.assertTrue(self.transport.sent[0]["waitFor"])
        self.assertEqual(self.transport.sent[0]["timeoutMs"], 2000)
        self.assertEqual(result.validation.decision, "passed")

    async def test_record_errors_carry_the_key_and_old_engines_get_a_clear_message(self):
        conn = self.connect(
            lambda q: {
                "status": "error",
                "message": "Thread ID is required"
                if q["threadKey"] == "old"
                else "Cannot add steps to completed thread",
            }
        )
        with self.assertRaises(ThreadifyError) as caught:
            async with conn.step("done", "x"):
                pass
        self.assertIn("completed thread", str(caught.exception))
        self.assertEqual(caught.exception.thread_key, "done")
        self.assertTrue(caught.exception.idempotency_key)
        with self.assertRaises(ThreadifyError) as caught:
            async with conn.step("old", "x"):
                pass
        self.assertEqual(caught.exception.code, "THREADIFY_UNSUPPORTED_ENGINE")
        self.assertEqual(self.transport.actions(), ["recordThreadEvent", "recordThreadEvent"])

    async def test_invalid_record_input_never_reaches_the_engine(self):
        conn = self.connect()
        for key in (
            None,
            "",
            " ",
            42,
            "é" * 513,
            {},
            {"thread_id": ""},
            {"thread_id": "t", "thread_key": "k"},
        ):
            with self.assertRaises((ValueError, TypeError)):
                async with conn.step(key, "s"):
                    self.fail("entered invalid scope")
        for name in (None, "", " "):
            with self.assertRaises(ValueError):
                async with conn.step("k", name):
                    self.fail("entered invalid scope")
        bad = [
            {"status": "skipped"},
            {"context": "x"},
            {"thread": {"rulebookName": "x"}},
            {"thread": {"refs": {"a": 1}}},
            {"thread": {"tags": [""]}},
            {"idempotency_key": " "},
            {"timeout": 0},
            {"service_name": ""},
            {"wait_for": 1},
        ]
        for kwargs in bad:
            with self.assertRaises((ValueError, TypeError), msg=str(kwargs)):
                async with conn.step("k", "s", **kwargs):
                    self.fail("entered invalid scope")
        conn._connected = False
        with self.assertRaises(ConnectionError):
            async with conn.step("k", "s"):
                self.fail("entered disconnected scope")
        conn._connected = True
        self.assertEqual(self.transport.sent, [])

    async def test_explicit_id_never_creates_joins_or_resolves_a_key(self):
        conn = self.connect()
        with self.assertRaises(ValueError):
            async with conn.step({"thread_id": "id1"}, "charge", thread={"label": "invalid"}):
                self.fail("entered invalid scope")
        async with conn.step({"thread_id": "id1"}, "charge", service_name="payment") as ctx:
            ctx.success("paid")
            self.assertFalse(self.transport.sent)
        self.assertEqual(self.transport.actions(), ["recordThreadEvent"])
        self.assertNotIn("threadKey", self.transport.sent[0])
        self.assertEqual(self.transport.sent[0]["threadId"], "id1")
        self.assertEqual(self.transport.sent[0]["serviceName"], "payment")
        self.assertEqual(ctx.result.thread_id, "id1")

    async def test_close_lets_in_flight_thread_and_its_step_finish_first(self):
        # The original bug: close() arrived between the thread reply and the step.
        def respond(q):
            if q["action"] == "thread":
                return {"threadId": "t1", "threadKey": q["threadKey"]}
            return {}

        conn = self.connect(respond)

        async def report():
            thread = await conn.thread("minion-focus:start")
            async with thread.step("start") as ctx:
                pass
            return ctx.result

        reported = asyncio.create_task(report())
        await asyncio.sleep(0)  # report() has sent thread() and awaits its reply
        await conn.close()
        result = await reported
        self.assertEqual(
            self.transport.actions(), ["thread", "recordThreadEvent", "closeConnection"]
        )
        self.assertEqual(result.thread_id, "t1")

    async def test_close_waits_no_longer_than_its_timeout(self):
        conn = self.connect(lambda q: {} if q["action"] == "closeConnection" else None)
        hung = asyncio.create_task(conn.thread("never-answered"))
        await asyncio.sleep(0)
        started = time.monotonic()
        await conn.close(timeout=0.1)
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.09)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(self.transport.actions()[-1], "closeConnection")
        with self.assertRaises(ConnectionError):
            await hung

    async def test_close_rejects_a_bad_timeout_without_closing(self):
        conn = self.connect()
        for timeout in (-1, float("inf"), float("nan"), True, "5"):
            with self.assertRaises(ValueError):
                await conn.close(timeout=timeout)
        self.assertTrue(conn.is_connected)
        self.assertEqual(self.transport.sent, [])
