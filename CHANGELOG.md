# Changelog

## [0.10.0] - 2026-12-19

### Added

- Added `connection.get_profile(...)`, `connection.get_profile_section(...)`, and `connection.list_profile_entities(...)` (and matching `DataRetriever` methods) for reading sectioned Entity Profile data and incremental ETL exports over `/v1/profiles`.

## [0.9.0] - 2026-12-18

### Changed (breaking)

- Replaced `@step(..., trigger_only=True)` with `triggered_step(name, run, ...)` and typed `TriggeredStepContext.input` for Engine-triggered worker steps registered via `Threadify.connect(..., steps=[...])`.

## [0.8.0] - 2026-12-16

### Changed (breaking)

- Removed the legacy WebSocket transport and `websockets` dependency; native HTTP/2 gRPC (`/threadify.v1.ThreadifyService/*`) is now the sole SDK transport.

## [0.7.0]

### Added

- `StepContext`, `SubStepContext`, `StepThreadOptions`, and `is_duplicate_error`.

### Changed (breaking)

- Native HTTP/2 gRPC (`/threadify.v1.ThreadifyService/*`) is now the sole SDK
  transport, replacing the legacy WebSocket transport and dropping the
  `websockets` dependency. Commands use typed protobuf RPCs, notifications and
  triggered steps use the `Watch` server stream, and ACKs are unary. Request
  cancellation reaches the server; URL prefixes and GraphQL reads are preserved.
  Multi-instance ingress must preserve session affinity (`x-threadify-session`).
  There is no automatic fallback or operation replay.
- Register trigger-only steps with `@step(name, trigger_only=True)` and `steps`. Queue a run from a rulebook with `ctx.triggerStep(name, input)`.

- Use `async with thread.step(name) as ctx` or `async with conn.step(key, name) as ctx`.
  These scopes replace the manual `ThreadStep` builder and `Connection.record()`.
  Both send one report on exit. There is no retry or separate thread lookup.
  Set optional details with synchronous `ctx.success()`, `ctx.failed()` and
  `ctx.error()`. Exceptions propagate after reporting. Child steps travel with
  the parent. Read the acknowledgement and optional validation from `ctx.result`.

- "Contract" is now "rulebook" everywhere, with no aliases, and needs an Engine
  with the same rename: the `contract` key in `ThreadOptions` and
  `StepThreadOptions` is now `rulebook`; `contract_id`, `contract_name` and
  `contract_version` on threads, notifications and archived threads are now
  `rulebook_id`, `rulebook_name` and `rulebook_version`; `get_contract_id()` is
  now `get_rulebook_id()`; `FIELD_CONTRACT_NAME` is now `FIELD_RULEBOOK_NAME`.
- `thread.can(step_name, options=None, *, context=None)` now asks permission
  before a side effect. It runs the rulebook's `before` rules with `context` and,
  when allowed, reserves the step for this invocation until it's reported or
  `grant.cancel()` is called. This is what `thread.wait_for(step_name)` used to
  do. The old read-only `can(action=..., goal=...)` is gone.
- `thread.wait_for(step_name, options=None, *, step_id=None)` now looks back: it
  returns once the latest report of the step (or the exact `step_id` event)
  succeeded and every rule on it passed, and raises `ThreadifyError` with
  `THREADIFY_VALIDATION_VIOLATED`, the new `THREADIFY_STEP_FAILED`, or
  `THREADIFY_VALIDATION_UNAVAILABLE` otherwise.

### Removed

- In-SDK OpenTelemetry exporter (`ThreadifySpanExporter`) and `threadify.mark()`
  (moved to standalone `threadify-otel`).
- `ThreadStep`, `Connection.record()`, `RecordThreadOptions`, `thread.get_step()`,
  and `thread.get_all_steps()`.
- `thread.should()`, `thread.next()`, `thread.wait_for_validation()` and the
  `CanDecision`, `ShouldDecision`, `NextDecision` and `NextPath` types. Use
  `thread.wait_for(step_name, step_id=...)` in place of `wait_for_validation`.

Needs an Engine that supports the `can` action and looking-back `waitFor`.

### Fixed

- `ArchivedStep.sub_steps()` now passes `$threadId: ID!` to match the Engine
  GraphQL schema.
- Normalize Engine notification sources `execution` and `validation` to SDK
  subscription names `step` and `rule`, matching the JavaScript and Go SDKs.

## [0.6.0] - 2026-12-05

### Added

- `Connection.record(thread_key, step_name, *, status=..., context=...,
  message=..., idempotency_key=..., service_name=..., thread=...,
  wait_for=..., timeout=...)` creates or resumes the thread and records the
  step in one message. Use it when nothing else needs the thread handle: a
  process that closes or exits mid-report can no longer leave a thread with no
  step. `thread` takes `label`, `contract`, `role`, `refs` and `tags`
  (`RecordThreadOptions`). Needs an Engine that accepts `threadKey` on
  `recordThreadEvent`; older Engines raise `THREADIFY_UNSUPPORTED_ENGINE`.
- `StepResult.thread_key`, set by `record()`.
- Team-scoped thread joining and OpenTelemetry correlation: `Connection.join()`
  accepts signed invite tokens (`token=...`) as the standard cross-team join
  path and surfaces `invite_required` errors when a plain `thread_id` belongs to
  another team. `ThreadifySpanExporter` supports `threadify.thread_token`,
  rejects conflicting `threadify.thread_token` and `threadify.thread_id`, and
  never auto-completes threads joined by explicit token or ID.

### Fixed

- `close(timeout=5.0)` waits for requests already sent (for example a
  `thread()` call and the step that follows it) before closing. Previously a
  close during `thread()` could drop the step that came next.
- `Connection.join()` now correlates responses by `requestId` so concurrent
  joins and unrelated error frames cannot interfere.

## [0.5.0] - 2026-12-04

### Breaking changes

- The Engine URL is now the required first argument:
  `Threadify.connect(engine_url, api_key, *, service_name=..., ...)` and
  `Threadify.create(engine_url, api_key, ...)`. There is no default hosted
  Engine any more; the SDK derives the WebSocket and GraphQL paths from the URL.
- Remove the `engine_url`, `ws_url` and `graphql_url` keyword arguments and the
  matching `ConnectOptions` fields, along with `DEFAULT_WS_URL` and
  `derive_graphql_url`.
- Remove `ThreadStep.add_private_context()`. Threadify has no private context;
  use `add_context()`.
- `Threadify.connect()` no longer accepts the legacy positional `service_name`
  and `ConnectOptions` arguments. Pass them as keywords.

### Added

- Decision helpers on threads: `can()`, `should()` and `next()` return typed
  `CanDecision`, `ShouldDecision` and `NextDecision` results.
- `subscribe()` and `unsubscribe()` accept the rulebook spelling of thread
  events: `$thread.completed`, `$thread.cancelled` and `$thread.*` work the same
  as `thread.completed`, `thread.cancelled` and `thread.*`.

### Changed

- Values are no longer sent twice as `private_<key>` fields.

## [0.4.0] - 2026-09-23

### Breaking changes

- Remove `Threadify.entity_profiles`, `EntityProfileManager`, `ManagementAPIError`
  and `profile_slug`. Create profile types and named profiles with `threadify-cli`;
  configure metrics in the Engine UI. Tracing and reference-based profile
  generation are unchanged. Remove the unused PyYAML dependency.

### Added

- Add `connection.thread(thread_key, label=, contract=, refs=, tags=)` to
  atomically create or resume a thread using a durable application identifier,
  with a new `ThreadOptions` type for the create/resume options.

### Changed

- Use `threadify.thread_key` throughout the OpenTelemetry exporter and OTLP
  ingestion for trace correlation, replacing the previous external-reference
  correlation attribute.

## [0.2.0](https://github.com/creativeJoe007/ThreadifyEngine/compare/threadify-sdk-python-v0.1.0...threadify-sdk-python-v0.2.0) (2026-02-19)


### Features

* Add GitHub Actions CI workflows for Go and Python SDKs and remove unnecessary docstrings from Python test files. ([2a48d71](https://github.com/creativeJoe007/ThreadifyEngine/commit/2a48d71641ca2101b600746e234041aa09951ac8))
* Configure automated releases for Go and Python SDKs, update Go … ([ac7c46d](https://github.com/creativeJoe007/ThreadifyEngine/commit/ac7c46d658c2bc3b91ceff5d629851d89825d3b9))
* Configure automated releases for Go and Python SDKs, update Go module import path, and add versioning. ([6dbcf36](https://github.com/creativeJoe007/ThreadifyEngine/commit/6dbcf360eeeb0bf7edeab9db9a26c84bdff3da18))
* improve Go and Python SDK step method chaining by propagating errors internally rather than returning them directly. ([fa3199b](https://github.com/creativeJoe007/ThreadifyEngine/commit/fa3199b419c9415681126a3c17ded69cd9a69ba0))
* Introduce basic usage and notification examples for Python and Go SDKs, alongside new thread tests and CI/CD workflow updates. ([755b3e3](https://github.com/creativeJoe007/ThreadifyEngine/commit/755b3e35cd21b0e76457add21d17db90afff344d))
* python sdk impl ([c3a54a4](https://github.com/creativeJoe007/ThreadifyEngine/commit/c3a54a453631c8fb3e3bef360386578263606b75))
