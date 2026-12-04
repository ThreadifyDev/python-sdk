# Changelog

## [Unreleased]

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
