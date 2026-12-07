import asyncio
import os
import sys

from threadify import Threadify, ThreadifyError
from threadify.models import WaitOptions


async def main():
    api_key = os.getenv("THREADIFY_API_KEY", "your-api-key")
    engine_url = os.getenv("THREADIFY_ENGINE_URL", "http://localhost:8081")

    if len(sys.argv) < 3:
        print("Usage: python async_notif.py <thread-id> <role>")
        return

    thread_id = sys.argv[1]
    role = sys.argv[2]

    async with await Threadify.connect(engine_url, api_key, service_name="inventory-service") as conn:
        # 1. Join an existing thread
        thread = await conn.join(thread_id=thread_id, role=role)
        print(f"Joined thread {thread_id} as {role}. Waiting for 'inventory_reserved'...")

        # 2. Wait until another service's step has happened and been judged correct
        try:
            result = await thread.wait_for("inventory_reserved", WaitOptions(timeout=60))
            print(f"inventory_reserved passed (event {result.step_id})")
        except ThreadifyError as error:
            # THREADIFY_WAIT_TIMEOUT, THREADIFY_VALIDATION_VIOLATED, THREADIFY_STEP_FAILED, ...
            print(f"inventory_reserved isn't correct yet: {error.code}: {error}")


if __name__ == "__main__":
    asyncio.run(main())
