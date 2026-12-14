"""Public WebSocket-era features exercised through the native gRPC transport."""

import asyncio

import grpc
import pytest

from threadify import Threadify, ThreadifyError
from threadify.models import InviteOptions, WaitOptions

from .test_grpc_transport import engine_server, response


async def test_grpc_legacy_lifecycle_invites_joins_and_links():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(
            url, "test-api-key", transport="grpc", service_name="orders-service"
        )
        try:
            thread = await conn.start(
                "Order", "flow", refs={"order": "123"}, tags=["legacy"], role="seller"
            )
            assert thread.rulebook_name == "flow"
            assert thread.rulebook_version == 3
            start = engine.find("StartThread")[1]
            assert start["refs"]["label"] == "Order"
            assert start["role"] == "seller"
            invite = await thread.invite_party(
                InviteOptions(role="reviewer", access_level="observer", expires_in="1h")
            )
            assert invite.token == "signed.invite.token"
            joined = await conn.join(token=invite.token)
            assert joined.access_level == "observer"
            await conn.join(thread_id=thread.thread_id, role="seller")
            joins = [call[1] for call in engine.calls if call[0] == "JoinThread"]
            assert joins[0]["threadToken"] == invite.token
            assert joins[1]["threadId"] == thread.thread_id
            assert joins[1]["role"] == "seller"
            linked = "11111111-2222-3333-4444-555555555555"
            await thread.link_thread(linked, "parent")
            assert thread.refs["linkedThread:parent"] == linked
            completed = await thread.complete("done")
            assert completed.status == "completed"
            thread = await conn.thread("order:cancelled")
            cancelled = await thread.close("abandoned")
            assert cancelled.status == "cancelled"
            ends = [call[1] for call in engine.calls if call[0] == "CloseThread"]
            assert [end["reason"] for end in ends] == ["done", "abandoned"]

            async def reject_join(name, fields, context):
                if name == "JoinThread":
                    return response(
                        action="joinThread",
                        status="error",
                        code="invite_required",
                        message="cross-team invite required",
                    )

            engine.respond = reject_join
            with pytest.raises(ThreadifyError) as error:
                await conn.join(thread_id="another-team-thread")
            assert error.value.code == "invite_required"
        finally:
            await conn.close()


async def test_grpc_full_record_step_substeps_and_metadata():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(
            url, "test-api-key", transport="grpc", service_name="orders-service"
        )
        try:
            thread = await conn.thread(
                "order:payload",
                {
                    "label": "Payload",
                    "rulebook": "flow",
                    "role": "seller",
                    "refs": {"order": "123"},
                    "tags": ["one", "two"],
                },
            )
            start = engine.find("StartThread")[1]
            assert start["label"] == "Payload" and start["rulebookName"] == "flow"
            assert start["tags"] == ["one", "two"]
            payload = {"nested": {"enabled": True}, "items": [1, "two", None]}
            async with thread.step("rich", wait_for=True, timeout=2) as ctx:
                ctx.idempotency_key("manual-key")
                ctx.add_context({"amount": 42, "flag": True})
                ctx.sub_step("received", payload)
                async with ctx.step("attempt") as child:
                    child.failed("declined")
                ctx.success({"message": "done", "details": payload})
                assert not any(c[0] == "RecordThreadEvent" for c in engine.calls)
            result = ctx.result
            assert result.validation.decision == "passed"
            record = engine.find("RecordThreadEvent")[1]
            assert record["idempotencyKey"] == "manual-key"
            assert record["context"] == {"amount": "42", "flag": "True"}
            assert record["threadify_metadata"]["details"] == payload
            assert record["subSteps"][0]["payload"] == payload
            assert record["subSteps"][1]["status"] == "failed"
            assert (
                record["startedAt"] and record["finishedAt"] and record["subSteps"][0]["recordedAt"]
            )
            async with thread.step("failed") as ctx:
                ctx.failed("failure details")
            async with thread.step("error") as ctx:
                ctx.error({"kind": "network"})
            async with conn.step(
                "order:keyed",
                "accepted",
                service_name="api",
                thread={
                    "label": "Keyed",
                    "rulebook": "flow",
                    "role": "seller",
                    "refs": {"order": "123"},
                    "tags": ["keyed"],
                },
                wait_for=True,
                timeout=2,
            ) as ctx:
                ctx.add_context({"total": 99})
                ctx.success({"extra": payload})
                ctx.idempotency_key("keyed-id")
            keyed = ctx.result
            assert keyed.thread_key == "order:keyed" and keyed.validation.decision == "passed"
            records = [call[1] for call in engine.calls if call[0] == "RecordThreadEvent"]
            assert records[1]["status"] == "failed"
            assert records[2]["status"] == "error"
            assert records[3]["thread"]["rulebookName"] == "flow"
            assert records[3]["serviceName"] == "api"
        finally:
            await conn.close()


async def test_grpc_permission_reservation_cancel_and_report():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key", transport="grpc")
        try:
            thread = await conn.thread("order:permissions")
            data = {"amount": 42, "allowed": True, "tags": ["a", None]}
            grant = await thread.can(
                "reserve", WaitOptions(invocation_id="invocation-cancel"), context=data
            )
            result = await grant.cancel()
            assert result.decision == "cancelled"
            grant = await thread.can(
                "reserve", WaitOptions(invocation_id="invocation-report"), context=data
            )
            async with thread.step("reserve"):
                pass
            can_calls = [call[1] for call in engine.calls if call[0] == "Can"]
            assert can_calls[0]["context"] == data and can_calls[1]["cancel"] is True
            assert engine.find("RecordThreadEvent")[1]["invocationId"] == grant.invocation_id
            assert "reserve" not in thread._invocation_grants
        finally:
            await conn.close()


@pytest.mark.parametrize(
    "decision,code",
    [
        ("passed", None),
        ("violated", "THREADIFY_VALIDATION_VIOLATED"),
        ("failed", "THREADIFY_STEP_FAILED"),
        ("unvalidated", "THREADIFY_VALIDATION_UNAVAILABLE"),
        ("timed_out", "THREADIFY_WAIT_TIMEOUT"),
        ("cancelled", "THREADIFY_WAIT_CANCELLED"),
        ("pending", "THREADIFY_SYNC_WAIT_UNSUPPORTED"),
    ],
)
async def test_grpc_wait_outcomes_and_exact_event_identity(decision, code):
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key", transport="grpc")
        try:
            thread = await conn.thread("order:waits")

            async def verdict(name, fields, context):
                if name == "WaitFor":
                    assert fields["stepId"] == "exact-event"
                    return response(
                        action="waitFor",
                        status="success",
                        decision=decision,
                        stepId="exact-event",
                        violations=[{"rule": "limit"}],
                    )

            engine.respond = verdict
            if code is None:
                result = await thread.wait_for("settled", step_id="exact-event")
                assert result.step_id == "exact-event"
            else:
                with pytest.raises(ThreadifyError) as error:
                    await thread.wait_for("settled", step_id="exact-event")
                assert error.value.code == code
        finally:
            await conn.close()


async def test_grpc_duplicate_reports_domain_denial_and_transport_error():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key", transport="grpc")
        try:
            thread = await conn.thread("order:errors")

            async def reject(name, fields, context):
                if name == "RecordThreadEvent":
                    return response(
                        action="recordThreadEvent",
                        status="error",
                        isDuplicate=True,
                        message="already recorded",
                        stepId="original-step",
                        threadId="thread-123",
                        threadKey=fields.get("threadKey"),
                    )
                if name == "Can":
                    return response(
                        action="can",
                        status="success",
                        decision="denied",
                        invocationId=fields["invocationId"],
                        message="limit exceeded",
                    )
                if name == "StartThread":
                    await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "quota exhausted")

            engine.respond = reject
            async with thread.step("duplicate") as ctx:
                pass
            assert ctx.result.duplicate
            async with conn.step("order:duplicate", "duplicate") as ctx:
                pass
            assert ctx.result.duplicate
            with pytest.raises(ThreadifyError) as denied:
                await thread.can("denied")
            assert denied.value.code == "THREADIFY_PERMISSION_DENIED"
            with pytest.raises(ThreadifyError) as quota:
                await conn.thread("quota")
            assert quota.value.response["code"] == "grpc_resource_exhausted"
            assert "quota exhausted" in str(quota.value)
        finally:
            await conn.close()


async def test_grpc_notification_wait_fails_on_stream_disconnect():
    async with engine_server() as (url, engine):
        conn = await Threadify.connect(url, "test-api-key", transport="grpc")
        pending = None
        try:
            thread = await conn.thread("order:notification-wait")
            pending = asyncio.create_task(
                thread.wait_for_notification("later", WaitOptions(timeout=30))
            )
            await asyncio.sleep(0)
            assert "later" in thread._pending_waits
            await engine.events.put(None)
            with pytest.raises(ConnectionError, match="closed"):
                await asyncio.wait_for(asyncio.shield(pending), 0.3)
        finally:
            if pending is not None:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
            await conn.close()
