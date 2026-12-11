# Changelog

## 0.4.1

### Fixed

- A fetch that `Sandbox.destroy()` cancelled is no longer asked again after a 429 or 503 (sync client). Under a burst of short-lived sandboxes, 0.4.0 sent those retries to sandboxes already being destroyed.

## 0.4.0

### Changed

- A create no longer waits for regional execution access. `create_sandbox` asks for none. Once the sandbox is running, the client fetches its access in the background, at most 8 calls at a time per client, in order. A command sent before the access has arrived runs through the API and never waits for it; later commands run on the regional origin. A fetch is asked again twice after a 429 or 503; one that still fails is not repeated for 5 seconds, or for 10 minutes when the sandbox has no regional route. A grant serves one command, so at best every other command runs on the regional origin. Worker threads end after 2 seconds idle.
- A new sandbox's first commands may therefore run through the API, which for a client far from the API's region is slower than the regional origin. A short burst of commands may end before the access arrives, and then it goes unused.
- A command no longer fails when its access cannot be fetched: it runs through the API.
- `Sandbox.destroy()` drops the sandbox's stored access and cancels its queued fetch. `close()` cancels every queued fetch.

### Added

- `Briq(execution_access=...)` and `AsyncBriq(execution_access=...)`, `"background"` (default) or `"inline"`, and the environment variable `BRIQ_SDK_ACCESS`. The argument wins over the variable; an unknown value of the variable is ignored.

### Deprecated

- `"inline"` access, which asks for the access in the create request as 0.3.0 did, makes the create wait for it. It will be removed in a later release.

## 0.3.0

### Fixed

- A command that a regional gateway refuses with 401 or 403 before running it now runs once through the API. It used to fail with `outcome_unknown`.

### Added

- Volumes: `Briq.volumes` and `AsyncBriq.volumes` list, read, update and delete your volumes (`Volume`, `Volumes`, `AsyncVolumes`).
- `sandbox_status(id)` returns a `SandboxStatus`.
- `SandboxInfo` carries `placed_at`, `ready_at`, `image_digest` and an opaque `host` id.
