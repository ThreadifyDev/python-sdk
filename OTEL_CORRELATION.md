# OTel thread keys

Identity precedence is:

1. `threadify.thread_token`: a signed invitation token (from `invite_party` or Dashboard **Invite a team / party**). Redeems the invite, attaches the caller's team to the thread, and binds the trace to it. Conflicts with a mismatched `threadify.thread_id` are rejected.
2. `threadify.thread_id`: an existing internal thread ID (same team only; targeting another team's thread fails with `invite_required`).
3. `threadify.thread_key`: application-owned run key (scoped per team).
4. `workflow.run_id`: optional fallback (scoped per team).
5. Trace-only correlation: fallback (scoped per team).

Different traces within the same team carrying the same thread key share a
thread and its pinned contract. Because keys and trace IDs are derived **per
team** (the `Default` team keeps the legacy unscoped derivation; non-default
teams derive isolated IDs per team), two different teams using the same key or
trace ID get separate threads — use `threadify.thread_token` for cross-team span
joining. Conflicting keys or contracts and closed threads are rejected by the
Engine.

```python
await connection.thread("agent-session:123", {
    "label": "Agent session",
    "contract": "agent_contract",
    "refs": {"customer_id": "123"},
})
exporter = connection.create_span_exporter({"useWorkflowRunId": False})

# Set this attribute on each turn, MCP call, and tool-call span.
span.set_attribute("threadify.thread_key", "agent-session:123")
```

The exporter calls `connection.thread(thread_key, options)` for keyed spans.
Initialize contracted sessions before reporting spans. Later spans omit
`threadify.contract` and load the stored contract version; explicitly supplying a
different contract fails without creating a replacement thread.

Omitting `useWorkflowRunId` enables workflow correlation. Setting it to `False`
ignores only `workflow.run_id`; explicit thread keys still apply. Set thread-key
attributes on all relevant spans, or a resource dedicated to that run. Keys are
trimmed, case-sensitive strings of at most 1024 UTF-8 bytes. Explicit thread keys
must not be blank; blank workflow run IDs fall through to trace-only correlation.
Use a unique key per logical run rather than a category.

Creation attributes include `threadify.label`, `threadify.contract`,
`threadify.service`, `threadify.role`, and `threadify.tags`. Step references use
`threadify.ref.*`, and `threadify.context.*` attributes become step context.
Root spans of keyed sessions do not finish the whole thread. For a free-form
keyed session, the Boolean span attribute `threadify.run.complete = True`
explicitly completes the run after all spans in that batch are recorded.
Contracted threads finish through their contract; the exporter does not close
them when a root span or explicit run-complete marker arrives. Spans attached
via `threadify.thread_token` or `threadify.thread_id` are also never
automatically completed on root export.

Trace/span IDs remain in step context and idempotency keys. A late conflicting
identity is rejected; existing stored threads are not merged. Trace-only spans
retain the internal trace correlation path, without inventing an application
thread key, and a free-form root can finish that trace's thread.

This WebSocket exporter requires the matching updated Engine. Standard
OTLP/HTTP exporters may use `/v1/traces?use_workflow_run_id=false`; both transports
share the Engine resolver.

Run `python -m unittest discover -s tests -p test_otel_correlation.py` with the
OTel optional dependencies installed.

Use `BatchSpanProcessor` so synchronous export runs off the connection's event
loop. `export()` returns failure for rejected or timed-out batches and attempts
remaining unrelated spans. A failed batch never triggers its completion markers.
Flush or shut down the provider with `await asyncio.to_thread(provider.force_flush)`
or `await asyncio.to_thread(provider.shutdown)` while the connection loop is still
running; then close the connection. Exporting synchronously on that event loop
returns failure instead of blocking it.
