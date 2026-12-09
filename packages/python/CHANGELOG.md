# Changelog

## 0.3.0

### Fixed

- A command that a regional gateway refuses with 401 or 403 before running it now runs once through the API. It used to fail with `outcome_unknown`.

### Added

- Volumes: `Briq.volumes` and `AsyncBriq.volumes` list, read, update and delete your volumes (`Volume`, `Volumes`, `AsyncVolumes`).
- `sandbox_status(id)` returns a `SandboxStatus`.
- `SandboxInfo` carries `placed_at`, `ready_at`, `image_digest` and an opaque `host` id.
