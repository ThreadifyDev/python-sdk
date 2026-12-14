"""Live WebSocket/gRPC feature matrix, launched by the Engine's isolated fixture.

Public SDK methods drive domain features. Private request/receive primitives
exercise the worker protocol, for which Python has no public job runner yet.
"""

import asyncio
import json
import os
import time
import urllib.request
from uuid import uuid4

from threadify import Threadify, ThreadifyError
from threadify.models import InviteOptions, WaitOptions


async def main():
    base = os.environ["THREADIFY_ENGINE_URL"]
    key = os.environ["THREADIFY_TEST_API_KEY"]
    transport = os.environ["THREADIFY_TEST_TRANSPORT"]
    suffix = uuid4().hex
    connections = []
    checks = []

    async def connect(token=key, name="python-parity"):
        conn = await Threadify.connect(base, token, service_name=name, transport=transport)
        connections.append(conn)
        return conn

    async def post(path, body):
        def send():
            req = urllib.request.Request(
                base + path,
                json.dumps(body).encode(),
                {"Content-Type": "application/json", "X-API-Key": key},
            )
            with urllib.request.urlopen(req, timeout=15) as response:
                return json.load(response)

        return await asyncio.to_thread(send)

    async def gql(query, variables):
        result = await post("/graphql", {"query": query, "variables": variables})
        assert not result.get("errors"), result.get("errors")
        return result["data"]

    async def publish(name, rules):
        source = (
            "const {rulebook,buildRule}=require('@threadify/rules');"
            f"module.exports=rulebook({json.dumps(name)},[{rules}]);"
        )
        await post("/v1/rulebooks/sync", {"source": source, "compiled": source, "publish": True})

    async def rpc(conn, action, **fields):
        return await conn._request({"action": action, **fields}, timeout=15)

    async def report(scope):
        async with scope as ctx:
            pass
        return ctx.result

    async def rejected(awaitable, code=None):
        try:
            await awaitable
        except Exception as exc:
            if code:
                assert isinstance(exc, ThreadifyError), repr(exc)
                actual = exc.code
                if actual == "THREADIFY_REQUEST_FAILED":
                    actual = getattr(exc, "response", {}).get("code")
                assert actual == code, (actual, code, str(exc))
            return exc
        raise AssertionError("expected rejection")

    async def until(read, predicate, label):
        deadline = time.monotonic() + 12
        while True:
            value = await read()
            if predicate(value):
                return value
            assert time.monotonic() < deadline, f"{label}: {value!r}"
            await asyncio.sleep(0.05)

    def passed(name):
        checks.append(name)
        print(f"PASS python/{transport}: {name}", flush=True)

    try:
        writer = await connect()
        peer = await connect(os.environ["THREADIFY_TEST_PEER_KEY"], "python-peer")
        cross = await connect(os.environ["THREADIFY_TEST_CROSS_KEY"], "python-cross")
        listener = await connect(name="python-listener")
        book = "python_parity_" + suffix
        await publish(
            book,
            """
            buildRule('accept',{on:'received',check(){}}),
            buildRule('reject',{on:'rejected',check(ctx){ctx.violate('expected violation')}}),
            buildRule('guard',{before:'guarded',check(ctx){if(Number(ctx.step.context.amount)<=0)ctx.deny('positive required')}})
        """,
        )
        await rpc(writer, "heartbeat")
        thread_key = "python:" + suffix
        thread = await writer.thread(
            thread_key,
            {
                "label": "Python parity",
                "rulebook": book + ":1",
                "refs": {"original": "yes"},
                "tags": ["parity"],
            },
        )
        resumed = await asyncio.gather(*(writer.thread(thread_key) for _ in range(6)))
        assert all(item.thread_id == thread.thread_id for item in resumed)
        assert thread.refs["original"] == "yes" and thread.rulebook_version == 1
        passed("connect, heartbeat, keyed creation and concurrent resume")

        assert (
            await peer.join(thread_id=thread.thread_id, role="peer")
        ).thread_id == thread.thread_id
        await rejected(cross.join(thread_id=thread.thread_id), "invite_required")
        invite = await thread.invite_party(
            InviteOptions(role="partner", access_level="participant", expires_in="5m")
        )
        assert invite.token and invite.expires_at
        assert (await cross.join(token=invite.token)).thread_id == thread.thread_id
        assert (await cross.join(token=invite.token)).thread_id == thread.thread_id
        await rejected(cross.join(token="invalid.invite.token"))
        passed("invitations and same-team/cross-team joins")

        await rejected(thread.can("guarded", context={"amount": 0}), "THREADIFY_PERMISSION_DENIED")
        grant = await thread.can("guarded", context={"amount": 1})
        assert grant.decision == "allowed"
        assert (await grant.cancel()).decision == "cancelled"
        grant = await thread.can("guarded", context={"amount": 1})
        async with thread.step("guarded", wait_for=True) as ctx:
            ctx.add_context({"amount": 1})
        assert ctx.result.validation.decision == "passed"
        assert "guarded" not in thread._invocation_grants
        result = await report(thread.step("received", wait_for=True))
        assert (await thread.wait_for("received", step_id=result.step_id)).decision == "passed"
        await rejected(
            report(thread.step("rejected", wait_for=True)), "THREADIFY_VALIDATION_VIOLATED"
        )
        async with thread.step("failed_step") as ctx:
            ctx.failed("expected failure")
        await rejected(thread.wait_for("failed_step"), "THREADIFY_STEP_FAILED")
        async with thread.step("error_step") as ctx:
            ctx.error({"reason": "expected error"})
        await rejected(thread.wait_for("error_step"), "THREADIFY_STEP_FAILED")
        await rejected(
            thread.wait_for("missing", WaitOptions(timeout=0.15)), "THREADIFY_WAIT_TIMEOUT"
        )
        pending = asyncio.create_task(thread.wait_for("missing", WaitOptions(timeout=5)))
        await asyncio.sleep(0.03)
        pending.cancel()
        try:
            await pending
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("wait was not cancelled")
        await thread.add_refs({"after_cancel": "yes"})
        passed(
            "permission grant lifecycle, validation outcomes, exact waits, timeout and cancellation"
        )

        rich_key = "python-rich:" + suffix
        rich = await writer.thread(
            rich_key, {"label": "Rich", "refs": {"origin": "python"}, "tags": ["rich"]}
        )
        payload = {"number": 42, "bool": False, "nil": None, "list": [1, "two"]}
        async with rich.step("rich") as ctx:
            ctx.idempotency_key("rich-once")
            ctx.add_context({"number": 42, "text": "é漢字"})
            ctx.sub_step("child", payload)
            ctx.success({"nested": payload})
        result = ctx.result
        async with rich.step("rich") as ctx:
            ctx.idempotency_key("rich-once")
        assert ctx.result.duplicate
        query = """query($id:ID!){thread(id:$id){id label refs tags steps{stepName latestStepID latestContext history{status context metadata} subSteps{name status payload recordedAt}}}}"""

        async def rich_data():
            return (await gql(query, {"id": rich.thread_id}))["thread"]

        stored = await until(
            rich_data,
            lambda value: (
                value and any(s["subSteps"] for s in value["steps"] if s["stepName"] == "rich")
            ),
            "persisted rich event",
        )
        step = next(s for s in stored["steps"] if s["stepName"] == "rich")
        assert step["latestStepID"] == result.step_id
        assert json.loads(step["subSteps"][0]["payload"]) == payload
        assert any("nested" in item["metadata"] for item in step["history"])
        assert len(step["history"]) == 1, "duplicate appended another event"
        assert stored["label"] == "Rich"
        archived = await writer.get_thread(rich.thread_id)
        assert archived.id == rich.thread_id
        atomic_key = "python-record:" + suffix

        async def record_once():
            defaults = {"label": "Atomic", "refs": {"source": "python"}, "tags": ["atomic"]}
            async with writer.step(atomic_key, "created", thread=defaults) as ctx:
                ctx.add_context({"amount": 7})
                ctx.idempotency_key("atomic-once")
            return ctx.result

        atomic = await record_once()
        assert atomic.thread_id and atomic.step_id and atomic.thread_key == atomic_key
        assert (await record_once()).duplicate
        async with writer.step({"thread_id": atomic.thread_id}, "follow_up") as ctx:
            async with ctx.step("child") as child:
                child.success("checked")
        assert ctx.result.thread_id == atomic.thread_id
        await rejected(
            rpc(
                writer,
                "recordThreadEvent",
                threadId=rich.thread_id,
                threadKey=rich_key,
                stepName="invalid",
            )
        )
        passed("rich public step payloads, atomic records, idempotency and persisted reads")

        delivered = asyncio.Queue()
        listener.subscribe("step.success", "notified", delivered.put_nowait)
        assert (await listener._wait_response(lambda msg: msg.get("action") == "subscribe"))[
            "status"
        ] == "success"
        waiting_thread = await listener.thread(thread_key)
        pending = asyncio.create_task(
            waiting_thread.wait_for_notification(
                "notified", WaitOptions(timeout=10, statuses=["success"])
            )
        )
        await asyncio.sleep(0)
        async with thread.step("notified") as ctx:
            ctx.idempotency_key(uuid4().hex)
        result = ctx.result
        notification = await asyncio.wait_for(delivered.get(), 10)
        assert (
            notification.step_id == result.step_id
            and notification.notification_type == "step.success"
        )
        assert (await pending).step_id == result.step_id
        notification.ack()
        assert (await listener._wait_response(lambda msg: msg.get("action") == "ack_notification"))[
            "status"
        ] == "success"
        listener.unsubscribe("step.success", "notified")
        assert (await listener._wait_response(lambda msg: msg.get("action") == "unsubscribe"))[
            "status"
        ] == "success"
        async with thread.step("notified", wait_for=True) as ctx:
            ctx.idempotency_key(uuid4().hex)
        result = ctx.result
        await asyncio.sleep(0.3)
        assert delivered.empty()
        listener.subscribe("step.success", delivered.put_nowait)
        assert (await listener._wait_response(lambda msg: msg.get("action") == "subscribe"))[
            "status"
        ] == "success"
        result = await report(thread.step("global_notified"))
        notification = await asyncio.wait_for(delivered.get(), 10)
        assert notification.step_id == result.step_id
        notification.ack()
        listener.unsubscribe("step.success")
        assert (await listener._wait_response(lambda msg: msg.get("action") == "unsubscribe"))[
            "status"
        ] == "success"
        listener.subscribe("rule.*", "received", delivered.put_nowait)
        assert (await listener._wait_response(lambda msg: msg.get("action") == "subscribe"))[
            "status"
        ] == "success"
        async with thread.step("received", wait_for=True) as ctx:
            ctx.idempotency_key(uuid4().hex)
        result = ctx.result
        notification = await asyncio.wait_for(delivered.get(), 10)
        assert (
            notification.step_id == result.step_id
            and notification.notification_type == "rule.passed"
        )
        notification.ack()
        listener.unsubscribe("rule.*", "received")
        assert (await listener._wait_response(lambda msg: msg.get("action") == "unsubscribe"))[
            "status"
        ] == "success"
        passed("step/global/rule notification callbacks, thread waits, ACK and unsubscribe")

        legacy = await writer.start("Legacy Python")
        await legacy.add_refs({"legacy": "yes"})
        await legacy.link_thread(thread.thread_id, "parent")
        assert (await legacy.complete("done")).status == "completed"
        await rejected(report(legacy.step("too_late")))
        cancelled = await writer.thread("python-cancel:" + suffix)
        assert (await cancelled.close("test")).status == "cancelled"
        await rejected(writer.thread("python-cancel:" + suffix))
        passed("legacy start, references, links, complete/cancel and late-write rejection")

        # No public job helper exists in Python: use its real request and Watch
        # dispatch paths, without mocking the Engine or constructing a new client.
        worker_name = "python_worker_" + suffix
        worker = await connect(name=worker_name)
        job_name = "python_job_" + suffix
        specs = {
            "concurrency": 1,
            "jobs": [
                {
                    "name": job_name,
                    "version": "1",
                    "retryAttempts": 3,
                    "retryBackoffMs": 10,
                    "inputSchema": {
                        "type": "object",
                        "properties": {"mode": {"type": "string"}},
                        "required": ["mode"],
                    },
                }
            ],
        }
        await rpc(worker, "register_jobs", **specs)
        other_worker = await connect(name="other_" + suffix)
        await rejected(
            rpc(
                other_worker,
                "register_jobs",
                jobs=[{**specs["jobs"][0], "inputSchema": {"type": "string"}}],
            ),
            "job_name_conflict",
        )
        modes = ["complete", "fail", "release", "retry", "disconnect"]
        job_book = "python_jobs_" + suffix
        rules = ",".join(
            "buildRule("
            + json.dumps(mode)
            + ",{on:"
            + json.dumps(mode)
            + ",check(ctx){ctx.triggerStep("
            + json.dumps(job_name)
            + ",{mode:"
            + json.dumps(mode)
            + "})}})"
            for mode in modes
        )
        await publish(job_book, rules)
        job_thread = await writer.thread("python-jobs:" + suffix, {"rulebook": job_book + ":1"})

        async def job_state(run_id):
            data = await gql(
                "query($id:String!){jobRuns(threadId:$id){id kind status output maxAttempts workerService workerVersion attemptCount steps{seq stepName output}}}",
                {"id": job_thread.thread_id},
            )
            return next((run for run in data["jobRuns"] if run["id"] == run_id), None)

        for mode in modes:
            await report(job_thread.step(mode, wait_for=True))
            run = await worker._wait_response(
                lambda msg, mode=mode: (
                    msg.get("action") == "job_run" and msg.get("input", {}).get("mode") == mode
                ),
                15,
            )
            lease = {"runId": run["runId"], "leaseToken": run["leaseToken"]}
            await rejected(
                rpc(worker, "job_heartbeat", **{**lease, "leaseToken": str(uuid4())}), "lease_lost"
            )
            await rpc(worker, "job_heartbeat", **lease)
            step = {**lease, "seq": 1, "stepName": "checkpoint"}
            assert not (await rpc(worker, "job_step_load", **step))["hit"]
            await rpc(
                worker,
                "job_step_save",
                **step,
                result=payload,
                context={"mode": mode},
                refs={"run": mode},
                privateKeys=[],
                hasCustomContext=True,
            )
            assert (await rpc(worker, "job_step_load", **step))["result"] == payload
            if mode == "fail":
                await rpc(
                    worker, "job_fail", **lease, error="expected terminal failure", retryable=False
                )
                await until(
                    lambda run_id=run["runId"]: job_state(run_id),
                    lambda value: value and value["status"] == "failed",
                    "terminal failure",
                )
                continue
            if mode in ("release", "retry", "disconnect"):
                if mode == "release":
                    await rpc(worker, "job_release", **lease, reason="release test")
                elif mode == "retry":
                    await rpc(worker, "job_fail", **lease, error="retry me")
                else:
                    # Drop the underlying socket/Watch without CloseConnection.
                    await worker._ws.close()
                    worker = await connect(name=worker_name)
                    await rpc(worker, "register_jobs", **specs)
                replay = await worker._wait_response(
                    lambda msg, run_id=run["runId"]: (
                        msg.get("action") == "job_run" and msg.get("runId") == run_id
                    ),
                    15,
                )
                assert replay["leaseToken"] != run["leaseToken"]
                if mode == "retry":
                    assert replay["attempt"] > run["attempt"]
                await rejected(rpc(worker, "job_complete", **lease, result={}), "lease_lost")
                lease["leaseToken"] = replay["leaseToken"]
                assert (await rpc(worker, "job_step_load", **{**step, **lease}))[
                    "result"
                ] == payload
            await rpc(worker, "job_complete", **lease, result=payload)
            stored = await until(
                lambda run_id=run["runId"]: job_state(run_id),
                lambda value: value and value["status"] == "completed",
                "completed job",
            )
            assert stored["output"] == payload and stored["kind"] == "app"
            assert stored["maxAttempts"] == 3 and stored["workerService"] == worker_name
            assert stored["workerVersion"] == "1" and stored["steps"][0]["stepName"] == "checkpoint"
        passed(
            "worker protocol, checkpoints, lease fencing, completion/failure/retry/release and abrupt disconnect recovery"
        )

        waiting_thread = await listener.thread(thread_key)
        pending = asyncio.create_task(
            waiting_thread.wait_for_notification("never", WaitOptions(timeout=30))
        )
        await asyncio.sleep(0)
        await listener._ws.close()
        try:
            await asyncio.wait_for(pending, 1)
        except ConnectionError:
            pass
        else:
            raise AssertionError("notification wait did not fail on disconnect")
        started = time.monotonic()
        await writer.close()
        assert time.monotonic() - started < 2
        passed("notification-wait disconnect cleanup and acknowledged close")
        print(json.dumps({"language": "python", "transport": transport, "checks": checks}))
    finally:
        await asyncio.gather(*(conn.close() for conn in connections), return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
