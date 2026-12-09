import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from threadify.otel_exporter import ThreadifySpanExporter


def span(attrs, trace=1, resource=None):
    return SimpleNamespace(
        name="tool.call",
        attributes=attrs,
        resource=SimpleNamespace(attributes=resource or {}),
        get_span_context=lambda: SimpleNamespace(trace_id=trace, span_id=2),
        events=[],
        status=None,
        start_time=None,
        end_time=None,
        parent=None,
    )


class CorrelationTests(unittest.IsolatedAsyncioTestCase):
    def fixture(self, options=None):
        thread = Mock(thread_id="thread-id", thread_key=None, contract_id="", contract_name="")
        thread.add_refs = AsyncMock()
        thread.complete = AsyncMock()
        thread.close = AsyncMock()
        step = thread.step.return_value
        step._event = {}
        step.success = AsyncMock()
        step.failed = AsyncMock()
        conn = SimpleNamespace(
            service_name="worker",
            thread=AsyncMock(return_value=thread),
            start=AsyncMock(return_value=thread),
            join=AsyncMock(return_value=thread),
        )
        return ThreadifySpanExporter(conn, options), conn, thread

    def test_selection(self):
        exporter, _, _ = self.fixture()
        self.assertEqual(exporter._thread_key(span({"workflow.run_id": "run"})), "run")
        self.assertEqual(
            exporter._thread_key(span({}, resource={"workflow.run_id": "resource"})), "resource"
        )
        self.assertEqual(
            exporter._thread_key(
                span({"threadify.thread_key": " explicit ", "workflow.run_id": "run"})
            ),
            "explicit",
        )
        self.assertIsNone(
            exporter._thread_key(span({"threadify.thread_id": "internal", "workflow.run_id": 4}))
        )
        disabled, _, _ = self.fixture({"useWorkflowRunId": False})
        self.assertIsNone(disabled._thread_key(span({"workflow.run_id": "run"})))
        self.assertEqual(
            disabled._thread_key(span({"threadify.thread_key": "explicit"})), "explicit"
        )
        with self.assertRaises(ValueError):
            exporter._thread_key(span({"threadify.thread_key": " "}))
        with self.assertRaises(TypeError):
            exporter._thread_key(span({"workflow.run_id": 4}))
        with self.assertRaises(ValueError):
            exporter._thread_key(span({"workflow.run_id": "é" * 513}))

    async def test_shared_spans_keep_open_and_revalidate(self):
        exporter, conn, thread = self.fixture()
        await exporter._do_process_span(
            span(
                {
                    "workflow.run_id": "run",
                    "threadify.contract": "a",
                    "threadify.ref.threadify.thread_key": "spoof",
                }
            )
        )
        await exporter._do_process_span(
            span({"workflow.run_id": "run", "threadify.contract": "b"}, trace=3)
        )
        self.assertEqual(conn.thread.await_count, 2)
        self.assertEqual(conn.thread.await_args.args[0], "run")
        self.assertEqual(conn.thread.await_args.args[1]["contract"], "b")
        conn.start.assert_not_awaited()
        thread.complete.assert_not_awaited()
        self.assertNotIn("otel_trace_id", thread.add_refs.await_args.args[0])
        self.assertNotIn("threadify.thread_key", thread.add_refs.await_args.args[0])
        keys = thread.step.return_value.idempotency_key.call_args_list
        self.assertNotEqual(keys[0].args, keys[1].args)
        await exporter._do_process_span(
            span({"workflow.run_id": "run", "threadify.run.complete": True}, trace=4)
        )
        thread.complete.assert_awaited_once()
        self.assertNotIn("contract", conn.thread.await_args.args[1])
        conn.thread.side_effect = RuntimeError("contract conflicts")
        with self.assertRaisesRegex(RuntimeError, "contract conflicts"):
            await exporter._do_process_span(span({"workflow.run_id": "run"}, trace=5))
        conn.start.assert_not_awaited()

    async def test_resumed_stored_contract_prevents_exporter_completion(self):
        exporter, conn, thread = self.fixture()
        thread.contract_id = "stored-contract"
        thread.contract_name = "agent"
        await exporter._do_process_span(
            span({"threadify.thread_key": "session", "threadify.run.complete": True})
        )
        self.assertNotIn("contract", conn.thread.await_args.args[1])
        thread.complete.assert_not_awaited()
        thread.close.assert_not_awaited()

    async def test_omitted_key_in_same_trace_resumes_previous_key(self):
        exporter, conn, thread = self.fixture()
        await exporter._do_process_span(span({"threadify.thread_key": "session"}))
        await exporter._do_process_span(span({}))
        self.assertEqual(conn.thread.await_count, 2)
        self.assertEqual(conn.thread.await_args.args[0], "session")
        conn.start.assert_not_awaited()
        thread.complete.assert_not_awaited()

    async def test_closed_key_error_does_not_record_or_fall_back(self):
        exporter, conn, thread = self.fixture()
        conn.thread.side_effect = RuntimeError("thread is closed")
        with self.assertRaisesRegex(RuntimeError, "thread is closed"):
            await exporter._do_process_span(span({"threadify.thread_key": "session"}))
        conn.start.assert_not_awaited()
        thread.step.assert_not_called()

    async def test_batch_completes_only_after_all_steps(self):
        exporter, _, thread = self.fixture()
        events = []
        thread.step.return_value.success.side_effect = lambda _: events.append("step")
        thread.complete.side_effect = lambda _: events.append("complete")
        await exporter._process_all(
            [
                span({"threadify.thread_key": "session", "threadify.run.complete": True}),
                span({"threadify.thread_key": "session"}, trace=2),
            ]
        )
        self.assertEqual(events, ["step", "step", "complete"])

    async def test_internal_id_is_joined_and_never_completed_by_root(self):
        exporter, conn, thread = self.fixture()
        await exporter._do_process_span(span({"threadify.thread_id": "internal"}))
        conn.join.assert_awaited_once_with("internal", "participant")
        conn.thread.assert_not_awaited()
        conn.start.assert_not_awaited()
        thread.complete.assert_not_awaited()

    async def test_thread_token_joins_by_token_skips_key_and_autocomplete(self):
        exporter, conn, thread = self.fixture()
        token = "eyJhbGciOiJIUzI1NiJ9.eyJ0aHJlYWRJZCI6InQtMSJ9.sig"
        self.assertIsNone(
            exporter._thread_key(
                span({"threadify.thread_token": token, "workflow.run_id": "run"})
            )
        )
        self.assertIsNone(
            exporter._thread_key(
                span({"workflow.run_id": "run"}, resource={"threadify.thread_token": token})
            )
        )

        await exporter._do_process_span(
            span(
                {
                    "threadify.thread_token": f"  {token}  ",
                    "threadify.thread_id": "thread-id",
                    "threadify.thread_key": "should-not-use-key",
                    "custom.attr": "ok",
                }
            )
        )
        conn.join.assert_awaited_once_with(token=token)
        conn.thread.assert_not_awaited()
        conn.start.assert_not_awaited()
        thread.complete.assert_not_awaited()
        thread.close.assert_not_awaited()
        step_ctx = thread.step.return_value.add_context.call_args.args[0]
        self.assertNotIn("threadify.thread_token", step_ctx)
        self.assertEqual(step_ctx["custom.attr"], "ok")

        # Resource-level threadify.thread_token also joins by token and skips auto-complete.
        await exporter._do_process_span(
            span({}, trace=9, resource={"threadify.thread_token": f" {token}\n"})
        )
        self.assertEqual(conn.join.await_count, 2)
        self.assertEqual(conn.join.await_args.kwargs, {"token": token})
        thread.complete.assert_not_awaited()

    async def test_root_span_without_token_on_token_or_id_joined_trace_never_completes(self):
        exporter, conn, thread = self.fixture()
        token = "eyJhbGciOiJIUzI1NiJ9.eyJ0aHJlYWRJZCI6InQtMSJ9.sig"

        child_token = span({"threadify.thread_token": token}, trace=11)
        child_token.parent = SimpleNamespace(span_id=99)
        root_after_token = span({}, trace=11)
        await exporter._do_process_span(child_token)
        await exporter._do_process_span(root_after_token)
        conn.join.assert_awaited_once_with(token=token)
        thread.complete.assert_not_awaited()
        thread.close.assert_not_awaited()

        child_id = span({"threadify.thread_id": "thread-id"}, trace=12)
        child_id.parent = SimpleNamespace(span_id=99)
        root_after_id = span({}, trace=12)
        await exporter._do_process_span(child_id)
        await exporter._do_process_span(root_after_id)
        thread.complete.assert_not_awaited()
        thread.close.assert_not_awaited()

    async def test_conflicting_thread_token_and_thread_id_rejects_without_poisoning_cache(self):
        exporter, conn, _ = self.fixture()
        token = "eyJhbGciOiJIUzI1NiJ9.eyJ0aHJlYWRJZCI6InQtMSJ9.sig"
        trace_num = 13
        trace_hex = format(trace_num, "032x")

        with self.assertRaisesRegex(
            ValueError, r"threadify\.thread_token conflicts with threadify\.thread_id"
        ):
            await exporter._do_process_span(
                span(
                    {"threadify.thread_token": token, "threadify.thread_id": "other-thread"},
                    trace=trace_num,
                )
            )
        self.assertNotIn(trace_hex, exporter._trace_threads)
        self.assertNotIn(trace_hex, exporter._explicit_target_traces)

        # Retry without mismatch succeeds.
        await exporter._do_process_span(
            span({"threadify.thread_token": token}, trace=trace_num)
        )
        self.assertEqual(conn.join.await_count, 2)

    async def test_cancelled_join_cleans_pending_future_and_avoids_deadlock(self):
        exporter, conn, thread = self.fixture()
        started = asyncio.Event()
        gate = asyncio.Event()

        async def blocked_join(*args, **kwargs):
            started.set()
            await gate.wait()
            return thread

        conn.join.side_effect = blocked_join
        trace_num = 14
        trace_hex = format(trace_num, "032x")

        task1 = asyncio.create_task(
            exporter._resolve_thread(span({"threadify.thread_token": "tok"}, trace=trace_num), trace_hex)
        )
        await started.wait()
        # A second waiter attaches to the in-flight future before task1 is cancelled.
        task2 = asyncio.create_task(
            exporter._resolve_thread(span({"threadify.thread_token": "tok"}, trace=trace_num), trace_hex)
        )
        await asyncio.sleep(0)

        task1.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task1
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task2, timeout=1.0)

        self.assertNotIn(trace_hex, exporter._trace_threads)
        self.assertNotIn(trace_hex, exporter._explicit_target_traces)

        # Subsequent span resolves cleanly once join succeeds.
        conn.join.side_effect = None
        conn.join.return_value = thread
        resolved = await exporter._resolve_thread(
            span({"threadify.thread_token": "tok"}, trace=trace_num), trace_hex
        )
        self.assertIs(resolved, thread)

    async def test_ttl_expiry_preserves_refreshed_entries(self):
        exporter, _, thread = self.fixture()
        exporter._cache_ttl_seconds = 0.05
        trace_hex = "a" * 32

        async def load_first():
            return thread

        await exporter._get_or_cache_trace_thread(trace_hex, load_first, explicit=True)
        await asyncio.sleep(0.03)
        # Replace with a refreshed entry before the first timer fires.
        exporter._trace_threads.pop(trace_hex, None)
        refreshed = Mock(thread_id="refreshed", thread_key=None, contract_id="", contract_name="")

        async def load_second():
            return refreshed

        await exporter._get_or_cache_trace_thread(trace_hex, load_second, explicit=True)
        await asyncio.sleep(0.03)
        # First timer has fired at t=0.05s, but refreshed entry (expires at t=0.08s) must remain.
        self.assertIn(trace_hex, exporter._trace_threads)
        self.assertIn(trace_hex, exporter._explicit_target_traces)
        await asyncio.sleep(0.04)
        self.assertNotIn(trace_hex, exporter._trace_threads)
        self.assertNotIn(trace_hex, exporter._explicit_target_traces)

    async def test_trace_only_compatibility_still_uses_trace_correlation(self):
        exporter, conn, thread = self.fixture()
        await exporter._do_process_span(span({}))
        self.assertEqual(conn.start.await_args.kwargs["refs"], {"otel_trace_id": "0" * 31 + "1"})
        conn.thread.assert_not_awaited()
        thread.complete.assert_awaited_once()

    async def test_restarted_exporter_recovers_key_from_trace_binding(self):
        exporter, conn, thread = self.fixture()
        thread.thread_key = "session"
        await exporter._do_process_span(span({}))
        conn.start.assert_awaited_once()
        thread.complete.assert_not_awaited()
        self.assertNotIn("otel_trace_id", thread.add_refs.await_args.args[0])
        await exporter._do_process_span(span({}))
        self.assertEqual(conn.thread.await_args.args[0], "session")


class ExportResultTests(unittest.IsolatedAsyncioTestCase):
    fixture = CorrelationTests.fixture

    async def test_worker_export_reports_failure_and_continues_unrelated_spans(self):
        import asyncio

        from opentelemetry.sdk.trace.export import SpanExportResult

        exporter, conn, thread = self.fixture()
        conn.is_connected = True
        conn.thread.side_effect = [RuntimeError("closed session"), thread]
        with self.assertLogs("threadify.otel", level="ERROR"):
            result = await asyncio.to_thread(
                exporter.export,
                [
                    span({"threadify.thread_key": "closed"}),
                    span({"threadify.thread_key": "open"}, trace=3),
                ],
            )
        self.assertEqual(result, SpanExportResult.FAILURE)
        self.assertEqual(conn.thread.await_count, 2)
        thread.step.return_value.success.assert_awaited_once()
        thread.complete.assert_not_awaited()
        self.assertFalse(await asyncio.to_thread(exporter.force_flush))

    async def test_export_waits_for_ack_and_flush_tracks_pending_work(self):
        import asyncio

        from opentelemetry.sdk.trace.export import SpanExportResult

        exporter, conn, thread = self.fixture()
        conn.is_connected = True
        entered, release = asyncio.Event(), asyncio.Event()

        async def delayed(*args):
            entered.set()
            await release.wait()
            return thread

        conn.thread.side_effect = delayed
        task = asyncio.create_task(
            asyncio.to_thread(exporter.export, [span({"threadify.thread_key": "open"})])
        )
        await entered.wait()
        self.assertFalse(task.done())
        self.assertFalse(await asyncio.to_thread(exporter.force_flush, 1))
        release.set()
        self.assertEqual(await task, SpanExportResult.SUCCESS)
        self.assertTrue(await asyncio.to_thread(exporter.force_flush))

    async def test_same_loop_export_fails_without_deadlocking_or_claiming_success(self):
        from opentelemetry.sdk.trace.export import SpanExportResult

        exporter, conn, _ = self.fixture()
        conn.is_connected = True
        with self.assertLogs("threadify.otel", level="ERROR"):
            result = exporter.export([span({"threadify.thread_key": "open"})])
        self.assertEqual(result, SpanExportResult.FAILURE)
        conn.thread.assert_not_awaited()

    async def test_worker_timeout_and_shutdown_are_observable(self):
        import asyncio

        from opentelemetry.sdk.trace.export import SpanExportResult

        exporter, conn, _ = self.fixture()
        conn.is_connected = True
        cancelled = asyncio.Event()

        async def blocked(*args):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        conn.thread.side_effect = blocked
        with self.assertLogs("threadify.otel", level="ERROR"):
            self.assertEqual(
                await asyncio.to_thread(
                    exporter.export, [span({"threadify.thread_key": "open"})], 10
                ),
                SpanExportResult.FAILURE,
            )
            await cancelled.wait()
            await asyncio.to_thread(exporter.shutdown)
        self.assertEqual(await asyncio.to_thread(exporter.export, []), SpanExportResult.FAILURE)

    async def test_batch_processor_flushes_before_connection_loop_shutdown(self):
        import asyncio

        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        exporter, conn, thread = self.fixture()
        conn.is_connected = True
        provider = TracerProvider()
        provider.add_span_processor(BatchSpanProcessor(exporter))
        try:
            with provider.get_tracer("regression").start_as_current_span(
                "tool", attributes={"threadify.thread_key": "session"}
            ):
                pass
            self.assertTrue(await asyncio.to_thread(provider.force_flush))
            thread.step.return_value.success.assert_awaited_once()
            self.assertTrue(await asyncio.to_thread(exporter.force_flush))
        finally:
            await asyncio.to_thread(provider.shutdown)


class MarkHelperTests(unittest.TestCase):
    def test_mark_sets_step_name_thread_key_and_context(self):
        from threadify import mark
        from threadify.otel_exporter import mark as otel_mark

        self.assertIs(mark, otel_mark)
        attrs: dict[str, object] = {}

        class FakeSpan:
            def set_attribute(self, key: str, value: object) -> None:
                attrs[key] = value

        fake = FakeSpan()
        ret = mark(
            fake,
            "charge_card",
            thread_key="order:42",
            context={"amount": 50, "currency": "USD", "retry": False, "meta": {"gw": "stripe"}, "skip": None},
        )
        self.assertIs(ret, fake)
        self.assertEqual(
            attrs,
            {
                "threadify.step_name": "charge_card",
                "threadify.thread_key": "order:42",
                "threadify.context.amount": 50,
                "threadify.context.currency": "USD",
                "threadify.context.retry": False,
                "threadify.context.meta": '{"gw": "stripe"}',
            },
        )
        self.assertIsNone(mark(None, "noop"))
        with self.assertRaises(ValueError):
            mark(fake, "   ")
        with self.assertRaises(ValueError):
            mark(fake, "ok", thread_key="")
