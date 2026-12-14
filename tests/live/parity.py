"""Python participant in the Engine's Python → Go → Python E2E test."""

import asyncio
import json
import os
import sys

from threadify import Threadify


async def main():
    conn = await Threadify.connect(
        os.environ["THREADIFY_ENGINE_URL"],
        os.environ["THREADIFY_API_KEY"],
        service_name="python-checkout",
    )
    try:
        if sys.argv[1] == "create":
            thread = await conn.thread(
                f"parity:{os.environ['THREADIFY_PARITY_ID']}",
                {
                    "label": "SDK parity",
                    "rulebook": os.environ["THREADIFY_RULEBOOK"],
                    "role": "python",
                    "refs": {"parity_id": os.environ["THREADIFY_PARITY_ID"]},
                },
            )
            async with thread.step("approval", wait_for=True) as ctx:
                ctx.success("approved")
            result = ctx.result
            assert result.validation.decision == "passed"
            print(json.dumps({"thread_id": thread.thread_id, "step_id": result.step_id}))
        else:
            thread = await conn.thread(f"parity:{os.environ['THREADIFY_PARITY_ID']}")
            assert thread.thread_id == os.environ["THREADIFY_THREAD_ID"]
            validation = await thread.wait_for("charge", step_id=os.environ["THREADIFY_STEP_ID"])
            assert validation.decision == "passed"
            await thread.can("finish")
            async with thread.step("finish", wait_for=True) as ctx:
                ctx.success("delivered")
            result = ctx.result
            assert result.validation.decision == "passed"
            for _ in range(100):
                found = await conn.get_threads_by_ref(
                    {"parity_id": os.environ["THREADIFY_PARITY_ID"]}
                )
                if found and found[0].status == "completed":
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("shared thread did not complete")
            print(json.dumps({"thread_id": thread.thread_id, "status": "completed"}))
    finally:
        await conn.close()


asyncio.run(main())
