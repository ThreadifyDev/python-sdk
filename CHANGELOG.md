# Changelog

## [Unreleased]

### Deprecated

- `ThreadStep.add_private_context()`: Threadify has no private context. It now
  emits a `DeprecationWarning`, behaves like `add_context()`, and no longer adds a
  duplicate `private_<key>` field.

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
