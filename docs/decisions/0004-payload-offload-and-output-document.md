# ADR 0004: Payload offload and the workflow output document

## Status
Accepted. Filesystem round trip verified by integration tests. The S3 adapter is verified against an
in-process S3-compatible HTTP stub (unit test) but has not been run against a live S3/MinIO endpoint.

## Decision
- Payloads larger than `SPINDLE_PAYLOAD_THRESHOLD_BYTES` (default 64 KiB) are stored as objects outside
  PostgreSQL; rows keep the object reference (backend, bucket, key, size, content type, SHA-256,
  created_at).
- Run inputs above the threshold are stored at `runs/<org>/<run>/input.json`. Task dispatch inputs go to
  `inputs/<org>/<run>/<task>/<attempt>.json` only when they exceed the threshold (small inputs are sent
  inline). Task outputs go to `outputs/<org>/<run>/<task>/<attempt>.json`.
- Workers receive an `input_ref` for offloaded dispatch inputs and load them with the same storage
  configuration (shared filesystem or S3). Checksums and sizes are verified on retrieval.
- A workflow run's output document is an object keyed by task key with the output of every completed
  task. Offloaded task outputs appear in that document as their stored object reference, not inlined.
  This keeps the run output bounded and preserves the provenance of large payloads. Task-level output
  endpoints expose the task output directly (inline or reference).

## Consequences
- PostgreSQL rows stay small and index-friendly; large blobs live in the configured store.
- Backends must be shared between API, scheduler and workers.
- Cleaning up objects after retention is an operational task not automated by the engine.
