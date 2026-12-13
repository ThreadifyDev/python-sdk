# Threadify Python SDK

Python SDK for [Threadify](https://threadify.dev) — Service-delivery intelligence that tracks every customer request from start to finish across every system, team, and partner.

- **Documentation:** [https://docs.threadify.dev](https://docs.threadify.dev)
- **Create an account:** [https://threadify.dev](https://threadify.dev)

## Installation

```bash
pip install threadify-sdk
```

For local development:

```bash
pip install -e ".[dev]"
```

## Quick Start

```python
import asyncio
import logging
from threadify import Threadify


async def main():
    try:
        conn = await Threadify.connect(
            "https://threadify.example.com",  # your Engine URL
            "your-api-key",
            service_name="orders-service",
        )
    except Exception as e:
        logging.error(f"Failed to connect: {e}")
        return

    try:
        thread = await conn.thread("order:ORD-123", {
            "label": "Order ORD-123",
            "rulebook": "order_processing",
            "role": "customer",
            "refs": {"order_id": "ORD-123"},
            "tags": ["priority"],
        })

        await thread.add_refs({"crm_id": "CRM-456"})
        
        # Easy chaining!
        await (
            thread.step("order_received")
            .add_context({"orderId": "ORD-123"})
            .success("Order accepted")
        )
    except Exception as e:
        logging.error(f"Error in thread: {e}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
```

The Engine URL is the first argument and is required: Threadify is self-hosted, so there is no default Engine. Use the URL from **Settings → Engine**. WebSocket and GraphQL paths are derived from it, including reverse-proxy prefixes.

## Native gRPC

Select gRPC explicitly for a compatible Engine:

```python
conn = await Threadify.connect(
    "https://threadify.example.com",
    api_key,
    transport="grpc",
    service_name="orders-service",
)
```

`Threadify.create(..., transport="grpc")` and `ConnectOptions(transport="grpc")`
work too. The default remains `"websocket"` during migration. Thread, step,
permission and wait methods retain their API; archived reads still use GraphQL.
Failed gRPC calls never trigger a WebSocket fallback or automatic replay.

The Engine ingress must support native HTTP/2 gRPC at
`/threadify.v1.ThreadifyService/*` under the supplied URL prefix. HTTPS verifies
TLS certificates; an explicit HTTP URL uses cleartext HTTP/2. Notifications use
a server stream and unary acknowledgements. Cancelling an SDK request cancels
its RPC without interrupting other requests.

Sessions belong to the Engine that accepted `Connect`. Use a URL pinned to one
Engine instance, or ingress routing that preserves that session's mapping using
`x-threadify-session`; ordinary round-robin request routing is unsupported.
After a session or delivery stream fails, reconnect explicitly and inspect any
uncertain operation before retrying it.

Generated protobuf messages ship with the package. Maintainers use
`python scripts/generate_proto.py [--check] [/path/to/sdk.proto]` with the pinned
`grpcio-tools==1.86.0` development dependency and the canonical Engine schema.

## Entity profiles

Track a customer's activity across workflows by setting up a profile type with
the [Threadify CLI](https://docs.threadify.dev/cli):

```yaml
# customers.yaml
name: Customers
type: [customer_id]
description: Customer workflows
```

```sh
threadify config set api-url https://threadify.example.com
threadify login
threadify profile-types create --file customers.yaml
threadify profiles create --type-id TYPE_ID --ref-value CUST-001 --name 'Jane Doe'
```

Use the returned profile type ID for `TYPE_ID`. Include `customer_id` in your
thread references to connect each workflow to its customer. Threadify can also
create profiles as matching activity arrives. Open **Entity Profiles** in the
dashboard to explore that history and configure metrics.

## Configuration

### Connect options

`Threadify.connect(engine_url, api_key, ...)` takes the Engine URL (one HTTP(S)
base, including any proxy prefix) and API key first, then these keyword arguments:

- `service_name`
- `debug`
- `max_in_flight`
- `connect_timeout`
- `transport` (`"websocket"` or `"grpc"`)

Example:

```python
from threadify import Threadify

conn = await Threadify.connect(
    "https://threadify.example.com",
    "your-api-key",
    service_name="inventory-service",
    debug=True,
)
```

### Join options

Use `Connection.join(...)` with an **invitation token** (standard across teams and external parties) or by **thread ID** (same team only):

- **Invitation token (standard):** Mint a token with `await thread.invite_party(...)` or from Dashboard **Invite a team / party**, then pass `token=...`. Redeeming the token grants the encoded role/access level and attaches the joining service's team to the thread.
- **Direct join by ID (same team only):** Pass `thread_id=...` and `role=...`. Only works when the caller belongs to a team already on the thread; calling `join(thread_id=...)` from another team raises `ThreadifyError` with `code == "invite_required"`.

```python
from threadify import InviteOptions, Threadify

# 1. Standard: create an invitation token and join with it (cross-team or external)
invitation = await owner_thread.invite_party(
    InviteOptions(role="supplier", access_level=Threadify.FOR_PARTICIPANT, expires_in="24h")
)
thread = await other_conn.join(token=invitation.token)

# 2. Same team only: direct join by thread_id (fails with invite_required across teams)
thread = await conn.join(
    thread_id="thread-123",
    role="supplier",
)
```

### Create or resume a thread

`await connection.thread(thread_key, options=None)` atomically creates or resumes
an application-owned key within the authenticated company and caller's team.
Keys are scoped **per team** (the `Default` team keeps the legacy unscoped
derivation; non-default teams derive isolated IDs per team, so two different
teams using the same key get separate threads). Use a session, order, or process
ID that your application already knows; you do not need to persist Threadify's
internal `thread_id` between requests.

```python
thread = await conn.thread("agent-session:123", {
    "label": "Agent session",
    "rulebook": "agent_rulebook",
    "refs": {"customer_id": "123"},
    "tags": ["priority"],
})

# A later request or another worker uses the same key without repeating options.
thread = await conn.thread("agent-session:123")
await thread.step("tool_call").add_context({"tool": "search"}).success()
```

The optional dictionary accepts `label`, `rulebook`, `refs`, `tags`,
`service_name`, and `role`. `ThreadOptions` is exported for type annotations.
Labels, rulebooks, service names, and roles must be non-empty strings when
supplied; refs map non-empty string keys to string values, and tags are a list
of non-empty strings.

Options are creation defaults. Resuming loads the stored label, refs, tags,
rulebook name, and pinned rulebook version into the returned handle. Repeating
an existing rulebook is allowed; supplying a conflicting rulebook fails without
changing the thread. Use `await thread.add_refs({...})` to change references
explicitly. Metadata is available as `thread.thread_key`, `thread.label`,
`thread.rulebook_name`, `thread.rulebook_version`, `thread.refs`, and `thread.tags`.

Keys are trimmed, case-sensitive strings of at most 1024 UTF-8 bytes. Concurrent
calls with the same key resolve to one thread. A key-only call on an unknown key
creates a free-form thread, so initialize rulebook-bound sessions before collectors
or other workers report activity. Closed, completed, and cancelled threads reject
acquisition and further writes; use a new key for a new process. `join()` remains
available for internal IDs and invitation tokens.

## Subscriptions

Preferred API:

- `subscribe(event, step_name, handler)`
- `unsubscribe(event, step_name)`

Supported event patterns:

- `step.success`
- `step.failed`
- `step.*`
- `rule.passed`
- `rule.violated`
- `rule.*`
- `*`

Example:

```python
def handle_notification(notification):
    if notification.is_violated:
        print(notification.message)



conn.subscribe("rule.violated", "payment_step", handle_notification)
```

## Versioning & Releases

This SDK follows [Semantic Versioning](https://semver.org/) and [Conventional Commits](https://www.conventionalcommits.org/). Releases are automated via GitHub Actions.

- `fix: ...` -> Patch bump
- `feat: ...` -> Minor bump
- `feat!: ...` or `BREAKING CHANGE: ...` -> Major bump

## OpenTelemetry Integration

OpenTelemetry ingestion is handled by the standalone [`threadify-otel`](https://docs.threadify.dev/opentelemetry) collector binary (`threadify otel install`). Set `threadify.step_name` and optional `threadify.thread_key` attributes on spans using the standard OpenTelemetry SDK and point your OTLP exporter at `threadify-otel`.

## Testing

To run the SDK tests, execute:

```bash
make test
```

Alternatively, use `pytest`:

```bash
python3 -m pytest
```


## Check before acting, wait for what happened

```python
from threadify import Threadify, WaitOptions, ThreadifyError

connection = await Threadify.connect("https://threadify.example.com", api_key, service_name="payments")
thread = await connection.thread("order:ORD-1001")

# Looking forward: may this step run next? Runs the rulebook's `before` rules with
# the data the step will carry, and reserves the step for this caller.
grant = await thread.can("charge", WaitOptions(timeout=15), context={"amount": 42})
# Execute the permitted business operation here.
result = await thread.step("charge").add_context({"amount": 42}).success("charged", wait_for=True, timeout=15)
assert result.validation.decision == "passed"

# Looking back: wait until a step has happened and been judged correct
# (it succeeded and every rule on it passed), from this service or another.
await thread.wait_for("funds_settled", WaitOptions(timeout=30))
# Or wait on one exact event, e.g. after a report wait timed out.
await thread.wait_for("charge", step_id=result.step_id)
```

`can()` raises `ThreadifyError` with `THREADIFY_PERMISSION_DENIED` when a rule
says no. On "allowed", the invocation ID is carried into the next report of that
step and its default idempotency key, which uses up the reservation; another
caller's `can()` for the same step waits until then. `wait_for()` raises
`THREADIFY_VALIDATION_VIOLATED`, `THREADIFY_STEP_FAILED` or
`THREADIFY_VALIDATION_UNAVAILABLE` when the step isn't correct. Each call sends
one request and waits for a final correlated response. The notification-based
helper is `wait_for_notification()`.

Timeouts are in **seconds**, at most 300. Cancelling the Python task or reaching
its timeout cancels the remote wait. Before reporting a granted operation, use
`await grant.cancel()` if you decide not to execute it. A disconnect rejects
pending requests immediately. No write is automatically retried; timeout errors
retain `invocation_id`, `idempotency_key`, or `step_id` where available for recovery.
A submitted event can still be persisted after its caller times out.

With `wait_for=True`, duplicate, violated, unavailable, and mismatched validation
responses raise `ThreadifyError` with a stable `code`; an ordinary acknowledgement
is not a validation result. Normal non-waiting duplicate reports keep the existing
`StepResult.duplicate` behavior. Rulebook definitions and Gherkin are enforced by
the Engine; SDKs select the rulebook and role rather than parsing rulebooks.

## Package CI and publishing

CI tests Python 3.10, 3.12, and 3.13, including wait-protocol regressions.
The `pypi-publish.yml` workflow validates a matching `vX.Y.Z` tag, builds a wheel
and source archive, checks metadata and wheel imports, then publishes using
[PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/using-a-publisher/).
Configure a trusted publisher for owner `ThreadifyDev`, repository `python-sdk`,
workflow `pypi-publish.yml`, environment `pypi` in the `threadify-sdk` PyPI project.
A manual workflow run builds artifacts without publishing. No release is created
by running local tests or pushing an ordinary branch.
