# Changelog

All notable changes and milestones in this repository.

## 2026-12-14 — SQLite Event Logs, Repair Visibility & Download Provenance

- **Durable SQLite logging**:
  - Upgraded controller SQLite schema (`metadata.sqlite3`, `user_version = 3`) with indexed `event_logs` and `chunk_repairs` tables.
  - Added `event_logs` to each worker's SQLite catalog (`catalog.sqlite3`) recording startup, chunk PUT/GET/retire, tombstones, `FAULT_INJECTED` (from `worker.corrupt`), `SCAN_FAULT_DETECTED`, `CHUNK_READ_FAULT`, integrity report delivery/acknowledgement, and `CHUNK_REPAIRED_ON_WORKER`.
  - Configured stdout logging (`common.logs`) across controller and worker services so all persisted events print live in container logs.
- **Explicit repair notifications & download provenance**:
  - Controller logs and prints prominent `CHUNK_REPAIRED` and `WORKER_REPAIRED` messages as soon as repairs complete, and surfaces `recent_repairs` in `GET /api/v1/admin/status`.
  - Downloads (`GET /api/v1/objects/{object_id}`) prefer healthy repaired copies when available, log per-chunk provenance (`DOWNLOAD_CHUNK_READ`, `DOWNLOAD_COMPLETED`), and return `X-Download-Used-Repaired-Chunk`, `X-Download-Summary`, `X-Download-Log-ID`, and `X-Download-Chunk-Sources` headers.
- **Always-available log & repair inspection**:
  - Added `GET /api/v1/admin/logs` (with filtering and `include_workers=true` merge), `GET /api/v1/admin/repairs`, and `GET /internal/workers/{worker_id}/logs`.
  - Added `python -m client logs` and `python -m client repairs`, enhanced `python -m client download` output with chunk provenance, and added offline SQLite log viewer `python -m common.logs --db <path>`.
- **Verification**:
  - Added `tests/controller/test_logging_and_repair_visibility.py`; full local suite passes **198 tests** (1 opt-in live test skipped).
  - Rebuilt and verified end-to-end in Docker Compose (bit-flip corruption on `worker2` → background detection → in-place repair from `worker1` → download confirmed built from repaired chunk on `worker2` → merged controller/worker SQLite logs and direct container SQLite viewer verified).

## 2026-11-18 — C2, C3 & C4 Complete (`course-v1`)

- Implemented B5 CLI (`python -m client`), controller status endpoint (`/api/v1/admin/status`), serial repair and excess-copy retirement (`A5`), worker background scrubber and real byte-corruption tool (`B4`), and six-demo walkthrough (`scripts/demo/course_walkthrough.py`).
- Passed 194 local tests, live C2 lifecycle checks, all six Docker Compose demonstrations, and independent teammate walkthroughs (`course-v1` at `4eb9979`).

## 2026-11-10 — A4 Public Metadata, List & Durable Deletion

- Added `GET /api/v1/objects`, `GET/PATCH /api/v1/objects/{id}/metadata` (direct custom-key merge with zero chunk writes), durable all-four-worker tombstone deletion (`DELETE /api/v1/objects/{id}`), and consistent sanitized JSON error envelopes (`94315b8`).

## 2026-11-09 — C0 & C1 Foundations (`c8b8ca0`)

- Implemented shared Pydantic wire models (`A1`), controller metadata store, worker registry, inventory reconciliation, 1 MB decimal chunking, rotating two-copy upload, and checked fallback download (`A2`/`A3`).
- Implemented durable worker chunk store, registration/heartbeat membership loop, tombstone cleanup fencing, Python 3.12 packaging, Dockerfile, and five-service Docker Compose stack (`B1`/`B2`/`B3`).
