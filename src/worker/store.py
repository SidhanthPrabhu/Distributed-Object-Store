"""Durable local placements. One worker process owns each volume."""

import json
import logging
import os
import shutil
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from threading import RLock
from uuid import UUID, uuid4

from common.errors import APIError
from common.logs import emit_console
from common.models import (
    ChunkPutHeaders, ChunkReadHeaders, ChunkReceipt, IntegrityReport, InventoryChunk,
    MutationHeaders, TombstoneReceipt, TombstoneRequest, WorkerIdentity, WorkerInventory,
)
from worker.config import WorkerConfig

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS worker (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    worker_id TEXT NOT NULL,
    storage_id TEXT NOT NULL,
    controller_epoch INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS operations (
    operation_sequence INTEGER PRIMARY KEY,
    operation_id TEXT NOT NULL UNIQUE,
    controller_epoch INTEGER NOT NULL,
    chunk_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('put', 'delete'))
);
CREATE TABLE IF NOT EXISTS placements (
    chunk_id TEXT PRIMARY KEY,
    object_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    length_bytes INTEGER,
    expected_sha256 TEXT,
    operation_sequence INTEGER NOT NULL REFERENCES operations(operation_sequence),
    state TEXT NOT NULL CHECK (
        state IN ('pending_put', 'pending_delete', 'valid', 'missing', 'corrupt', 'retired')
    ),
    last_verified_at TEXT
);
CREATE INDEX IF NOT EXISTS placements_by_generation ON placements(object_id, generation);
CREATE TABLE IF NOT EXISTS scan_cursor (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), chunk_id TEXT NOT NULL
);
INSERT OR IGNORE INTO scan_cursor VALUES (1, '');
CREATE TABLE IF NOT EXISTS scan_faults (
    chunk_id TEXT PRIMARY KEY REFERENCES placements(chunk_id),
    report_id TEXT NOT NULL UNIQUE, report TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS scan_faults_pending ON scan_faults(acknowledged, chunk_id);
CREATE TABLE IF NOT EXISTS object_tombstones (
    object_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    operation_id TEXT NOT NULL UNIQUE,
    controller_epoch INTEGER NOT NULL,
    operation_sequence INTEGER NOT NULL UNIQUE,
    cleanup_complete INTEGER NOT NULL DEFAULT 0 CHECK (cleanup_complete IN (0, 1)),
    PRIMARY KEY (object_id, generation)
);
CREATE TABLE IF NOT EXISTS tombstone_history (
    object_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    operation_id TEXT NOT NULL UNIQUE,
    controller_epoch INTEGER NOT NULL,
    operation_sequence INTEGER PRIMARY KEY,
    FOREIGN KEY (object_id, generation) REFERENCES object_tombstones(object_id, generation)
);
CREATE TABLE IF NOT EXISTS event_logs (
    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    level TEXT NOT NULL,
    component TEXT NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    object_id TEXT,
    chunk_id TEXT,
    worker_id TEXT,
    details TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS worker_event_logs_ts ON event_logs(timestamp DESC, log_id DESC);
"""


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class ChunkStore:
    def __init__(self, config: WorkerConfig):
        self._lock = RLock()
        self.scan_degraded = False
        self._closed = False
        self._max_length = config.chunk_size_bytes
        self._chunks = config.data_dir / "chunks"
        self._chunks.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(config.data_dir / "catalog.sqlite3", check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute("PRAGMA busy_timeout = 5000")
            self._db.execute("PRAGMA journal_mode = WAL")
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.execute("PRAGMA foreign_keys = ON")
            self._db.executescript(SCHEMA)
            with self._db:
                self._db.execute(
                    "INSERT OR IGNORE INTO worker VALUES (1, ?, ?, 0)",
                    (config.worker_id, str(uuid4())),
                )
            worker = self._db.execute("SELECT * FROM worker WHERE singleton = 1").fetchone()
            if worker["worker_id"] != config.worker_id:
                raise ValueError("The worker volume belongs to a different worker")
            self.identity = WorkerIdentity(
                worker_id=config.worker_id, storage_id=worker["storage_id"], boot_id=uuid4(),
            )
            sync_directory(config.data_dir)
            sync_directory(config.data_dir.parent)
            self._recover_tombstones()
            self._recover()
            self.log_event(
                "worker.store",
                "INFO",
                "WORKER_STARTED",
                f"Worker {config.worker_id} store initialized (storage_id={worker['storage_id']}, boot_id={self.identity.boot_id})",
                details={"storage_id": str(worker["storage_id"]), "boot_id": str(self.identity.boot_id)},
            )
        except BaseException:
            self._closed = True
            self._db.close()
            raise

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self._db.close()

    def log_event(
        self,
        component: str,
        level: str,
        event_type: str,
        message: str,
        *,
        object_id: str | UUID | None = None,
        chunk_id: str | UUID | None = None,
        details: dict | None = None,
    ) -> int:
        ts = datetime.now(timezone.utc).isoformat()
        level_norm = level.upper()
        payload = json.dumps(details or {}, allow_nan=False, default=str)
        worker_id = self.identity.worker_id
        log_id = -1
        with self._lock:
            if not self._closed:
                try:
                    with self._db:
                        cur = self._db.execute(
                            """INSERT INTO event_logs (
                                timestamp, level, component, event_type, message,
                                object_id, chunk_id, worker_id, details
                            ) VALUES (?,?,?,?,?,?,?,?,?)""",
                            (
                                ts,
                                level_norm,
                                component,
                                event_type,
                                message,
                                str(object_id) if object_id is not None else None,
                                str(chunk_id) if chunk_id is not None else None,
                                worker_id,
                                payload,
                            ),
                        )
                        log_id = int(cur.lastrowid)
                except sqlite3.Error:
                    logger.warning("Failed to persist worker log entry (%s)", event_type)
        emit_console(component, level_norm, event_type, message)
        return log_id

    def query_logs(
        self,
        *,
        limit: int = 100,
        level: str | None = None,
        event_type: str | None = None,
        object_id: str | None = None,
        chunk_id: str | None = None,
        component: str | None = None,
    ) -> list[dict]:
        clauses = []
        params: list = []
        if level:
            clauses.append("level = ?")
            params.append(level.upper())
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type)
        if object_id:
            clauses.append("object_id = ?")
            params.append(str(object_id))
        if chunk_id:
            clauses.append("chunk_id = ?")
            params.append(str(chunk_id))
        if component:
            clauses.append("component LIKE ?")
            params.append(f"%{component}%")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        bounded = max(1, min(int(limit), 10_000))
        params.append(bounded)
        with self._access():
            rows = self._db.execute(
                f"SELECT * FROM event_logs {where} ORDER BY log_id DESC LIMIT ?",
                params,
            ).fetchall()
        result = []
        for row in reversed(rows):
            item = dict(row)
            try:
                item["details"] = json.loads(item["details"])
            except ValueError:
                pass
            result.append(item)
        return result

    @contextmanager
    def _access(self) -> Iterator[None]:
        with self._lock:
            try:
                yield
            except (OSError, sqlite3.Error) as exc:
                logger.exception("Worker storage operation failed")
                raise APIError(503, "storage_unavailable", "Worker storage operation failed") from exc

    def _path(self, chunk_id: str) -> Path:
        return self._chunks / f"{chunk_id}.bin"

    def _stage(self, chunk_id: str) -> Path:
        return self._chunks / f"{chunk_id}.stage"

    def _placement(self, chunk_id: str) -> sqlite3.Row | None:
        return self._db.execute(
            "SELECT * FROM placements WHERE chunk_id = ?", (chunk_id,),
        ).fetchone()

    def free_bytes(self) -> int:
        with self._access():
            return shutil.disk_usage(self._chunks).free

    def _check_epoch(self, epoch: int) -> None:
        current = self._db.execute("SELECT controller_epoch FROM worker").fetchone()[0]
        if epoch < current:
            raise APIError(409, "stale_mutation", "Controller epoch has been superseded")

    def _advance_epoch(self, epoch: int) -> None:
        self._db.execute("UPDATE worker SET controller_epoch = ? WHERE controller_epoch < ?", (epoch, epoch))

    def observe_controller_epoch(self, epoch: int) -> None:
        """Fence old mutations as soon as the worker hears from a new controller boot."""
        with self._access(), self._db:
            self._check_epoch(epoch)
            self._advance_epoch(epoch)

    def _tombstone_operations(self, operation_id: str, sequence: int) -> list[sqlite3.Row]:
        return self._db.execute(
            """SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
               FROM object_tombstones WHERE operation_id = ? OR operation_sequence = ?
               UNION ALL
               SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
               FROM tombstone_history WHERE operation_id = ? OR operation_sequence = ?""",
            (operation_id, sequence, operation_id, sequence),
        ).fetchall()

    def _check_mutation(self, chunk_id: str, headers: MutationHeaders, kind: str,
                        row: sqlite3.Row | None) -> bool:
        """Return whether this is a retry of the current placement mutation."""
        self._check_epoch(headers.controller_epoch)
        if row is not None:
            if headers.operation_sequence < row["operation_sequence"]:
                raise APIError(409, "stale_mutation", "Placement mutation has been superseded")
            if (row["object_id"], row["generation"]) != (
                str(headers.object_id), str(headers.generation),
            ):
                raise APIError(409, "identity_conflict", "Chunk belongs to a different object generation")

        if self._tombstone_operations(str(headers.operation_id), headers.operation_sequence):
            raise APIError(409, "operation_conflict", "Mutation identity was already used")
        previous = self._db.execute(
            """SELECT operation_sequence, operation_id, controller_epoch, chunk_id, kind
               FROM operations WHERE operation_sequence = ? OR operation_id = ?""",
            (headers.operation_sequence, str(headers.operation_id)),
        ).fetchall()
        expected = (
            headers.operation_sequence, str(headers.operation_id), headers.controller_epoch,
            chunk_id, kind,
        )
        if previous and (len(previous) != 1 or tuple(previous[0]) != expected):
            raise APIError(409, "operation_conflict", "Mutation identity was already used")
        return bool(previous)

    def _begin(self, chunk_id: str, headers: MutationHeaders, kind: str,
               length: int | None, digest: str | None) -> None:
        # Journal ownership before creating a staging file or removing files.
        with self._db:
            self._advance_epoch(headers.controller_epoch)
            self._db.execute(
                "INSERT INTO operations VALUES (?, ?, ?, ?, ?)",
                (headers.operation_sequence, str(headers.operation_id),
                 headers.controller_epoch, chunk_id, kind),
            )
            self._db.execute(
                """INSERT INTO placements VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
                   ON CONFLICT(chunk_id) DO UPDATE SET
                       length_bytes = coalesce(placements.length_bytes, excluded.length_bytes),
                       expected_sha256 = coalesce(placements.expected_sha256, excluded.expected_sha256),
                       operation_sequence = excluded.operation_sequence,
                       state = excluded.state""",
                (chunk_id, str(headers.object_id), str(headers.generation), length, digest,
                 headers.operation_sequence, f"pending_{kind}"),
            )

    def _set_state(self, chunk_id: str, state: str) -> None:
        verified_at = datetime.now(timezone.utc).isoformat() if state == "valid" else None
        with self._db:
            self._db.execute(
                """UPDATE placements SET state = ?,
                          last_verified_at = coalesce(?, last_verified_at) WHERE chunk_id = ?""",
                (state, verified_at, chunk_id),
            )
            if state in {"valid", "retired"}:
                self._db.execute("DELETE FROM scan_faults WHERE chunk_id = ?", (chunk_id,))

    def scan_once(self) -> None:
        """Verify one catalog placement and commit the cursor with any fault."""
        with self._access():
            cursor = self._db.execute("SELECT chunk_id FROM scan_cursor").fetchone()[0]
            query = """SELECT * FROM placements WHERE chunk_id > ?
                AND state IN ('valid', 'missing', 'corrupt') ORDER BY chunk_id LIMIT 1"""
            row = self._db.execute(query, (cursor,)).fetchone()
            if row is None:
                row = self._db.execute(query, ("",)).fetchone()
            if row is None:
                return
            key = row["chunk_id"]
            now = datetime.now(timezone.utc)
            try:
                state, _ = self._check_file(self._path(key), row["length_bytes"], row["expected_sha256"])
            except OSError:
                state = "read_error"
            previous_state = row["state"]
            new_report_id = None
            with self._db:
                if state == "valid":
                    self._db.execute("UPDATE placements SET state='valid', last_verified_at=? WHERE chunk_id=?",
                                     (now.isoformat(), key))
                    self._db.execute("DELETE FROM scan_faults WHERE chunk_id=?", (key,))
                else:
                    if state != "read_error":
                        self._db.execute("UPDATE placements SET state=? WHERE chunk_id=?", (state, key))
                    if not self._db.execute("SELECT 1 FROM scan_faults WHERE chunk_id=?", (key,)).fetchone():
                        report = IntegrityReport(report_id=uuid4(), chunk_id=key, object_id=row["object_id"],
                                                 generation=row["generation"], observed_at=now, outcome=state)
                        new_report_id = str(report.report_id)
                        self._db.execute("INSERT INTO scan_faults VALUES (?,?,?,0)",
                                         (key, new_report_id, report.model_dump_json()))
                self._db.execute("UPDATE scan_cursor SET chunk_id=? WHERE singleton=1", (key,))
            if state != "valid" and new_report_id is not None:
                self.log_event(
                    "worker.store",
                    "WARNING",
                    "SCAN_FAULT_DETECTED",
                    (
                        f"Background scan on {self.identity.worker_id} detected {state} chunk {key} "
                        f"(object {row['object_id']}, report_id={new_report_id})"
                    ),
                    object_id=row["object_id"],
                    chunk_id=key,
                    details={"outcome": state, "report_id": new_report_id, "previous_state": previous_state},
                )
            elif state == "valid" and previous_state != "valid":
                self.log_event(
                    "worker.store",
                    "INFO",
                    "SCAN_RECOVERED",
                    f"Background scan on {self.identity.worker_id} verified chunk {key} is now valid (was {previous_state})",
                    object_id=row["object_id"],
                    chunk_id=key,
                    details={"previous_state": previous_state},
                )

    def integrity_batch(self) -> tuple[list[IntegrityReport], bool]:
        with self._access():
            rows = self._db.execute("""SELECT report FROM scan_faults WHERE acknowledged=0
                ORDER BY chunk_id LIMIT 101""").fetchall()
            return [IntegrityReport.model_validate_json(row[0]) for row in rows[:100]], (
                len(rows) > 100 or self.scan_degraded)

    def acknowledge_reports(self, ids: list[UUID]) -> None:
        if ids:
            with self._access(), self._db:
                self._db.executemany("UPDATE scan_faults SET acknowledged=1 WHERE report_id=?",
                                     [(str(report_id),) for report_id in ids])
            self.log_event(
                "worker.store",
                "INFO",
                "INTEGRITY_REPORT_ACKNOWLEDGED",
                f"Controller acknowledged {len(ids)} integrity report(s) from {self.identity.worker_id}",
                details={"report_ids": [str(rid) for rid in ids]},
            )

    @staticmethod
    def _check_file(path: Path, length: int, digest: str) -> tuple[str, bytes]:
        try:
            with path.open("rb") as source:
                data = source.read(length + 1)
        except FileNotFoundError:
            return "missing", b""
        if len(data) != length or sha256(data).hexdigest() != digest:
            return "corrupt", b""
        return "valid", data

    def _publish(self, chunk_id: str) -> None:
        os.replace(self._stage(chunk_id), self._path(chunk_id))
        sync_directory(self._chunks)
        self._set_state(chunk_id, "valid")

    def _remove_files(self, chunk_id: str) -> None:
        self._path(chunk_id).unlink(missing_ok=True)
        self._stage(chunk_id).unlink(missing_ok=True)

    def _retire(self, chunk_id: str) -> None:
        self._remove_files(chunk_id)
        sync_directory(self._chunks)
        self._set_state(chunk_id, "retired")

    def _finish_tombstone(self, object_id: str, generation: str) -> None:
        rows = self._db.execute(
            "SELECT chunk_id FROM placements WHERE object_id = ? AND generation = ?",
            (object_id, generation),
        )
        for row in rows:
            self._remove_files(row["chunk_id"])
        sync_directory(self._chunks)
        with self._db:
            self._db.execute(
                """UPDATE object_tombstones SET cleanup_complete = 1
                   WHERE object_id = ? AND generation = ?""",
                (object_id, generation),
            )

    def _recover_tombstones(self) -> None:
        pending = self._db.execute(
            "SELECT object_id, generation FROM object_tombstones WHERE cleanup_complete = 0",
        ).fetchall()
        for row in pending:
            self._finish_tombstone(row["object_id"], row["generation"])

    def _recover(self) -> None:
        rows = self._db.execute(
            "SELECT * FROM placements WHERE state IN ('pending_put', 'pending_delete')",
        ).fetchall()
        for row in rows:
            chunk_id = row["chunk_id"]
            if row["state"] == "pending_delete":
                self._retire(chunk_id)
                continue
            expected = (row["length_bytes"], row["expected_sha256"])
            if self._check_file(self._stage(chunk_id), *expected)[0] == "valid":
                self._publish(chunk_id)
            elif self._check_file(self._path(chunk_id), *expected)[0] == "valid":
                # The previous process renamed the flushed stage before committing.
                sync_directory(self._chunks)
                self._set_state(chunk_id, "valid")
            # An unrecoverable pending intent remains fenced and can be retried.
        for stage in self._chunks.glob("*.stage"):
            stage.unlink()
        sync_directory(self._chunks)

    def put(self, chunk_id: UUID, headers: ChunkPutHeaders, data: bytes | bytearray) -> ChunkReceipt:
        if len(data) != headers.length_bytes or len(data) > self._max_length:
            raise APIError(400, "invalid_chunk_length", "Chunk body does not match the allowed length")
        if sha256(data).hexdigest() != headers.sha256:
            raise APIError(400, "invalid_chunk_checksum", "Chunk body does not match the expected SHA-256")
        key = str(chunk_id)
        with self._access():
            if self._db.execute(
                "SELECT 1 FROM object_tombstones WHERE object_id = ? AND generation = ?",
                (str(headers.object_id), str(headers.generation)),
            ).fetchone() is not None:
                raise APIError(409, "object_tombstoned", "Object generation has been deleted")
            row = self._placement(key)
            retry = self._check_mutation(key, headers, "put", row)
            expected = (headers.length_bytes, headers.sha256)
            if row is not None and row["expected_sha256"] is not None:
                if (row["length_bytes"], row["expected_sha256"]) != expected:
                    raise APIError(409, "identity_conflict", "Chunk content identity cannot change")

            previous_state = row["state"] if row is not None else None
            if retry and row["state"] != "pending_put":
                # A completed operation can only be replayed against a checked copy.
                self._read_checked(key, *expected)
            else:
                if not retry:
                    self._begin(key, headers, "put", *expected)
                with self._stage(key).open("wb") as staged:
                    staged.write(data)
                    staged.flush()
                    os.fsync(staged.fileno())
                sync_directory(self._chunks)
                self._publish(key)
                if previous_state in {"corrupt", "missing"}:
                    self.log_event(
                        "worker.store",
                        "INFO",
                        "CHUNK_REPAIRED_ON_WORKER",
                        (
                            f"WORKER CHUNK REPAIRED: {self.identity.worker_id} replaced {previous_state} "
                            f"chunk {key} (object {headers.object_id}, {headers.length_bytes} bytes, "
                            f"op_seq={headers.operation_sequence})"
                        ),
                        object_id=headers.object_id,
                        chunk_id=key,
                        details={
                            "previous_state": previous_state,
                            "length_bytes": headers.length_bytes,
                            "sha256": headers.sha256,
                            "operation_sequence": headers.operation_sequence,
                        },
                    )
                else:
                    self.log_event(
                        "worker.store",
                        "INFO",
                        "CHUNK_PUT_STORED",
                        (
                            f"Stored chunk {key} (object {headers.object_id}, {headers.length_bytes} bytes, "
                            f"op_seq={headers.operation_sequence}) on {self.identity.worker_id}"
                        ),
                        object_id=headers.object_id,
                        chunk_id=key,
                        details={
                            "length_bytes": headers.length_bytes,
                            "sha256": headers.sha256,
                            "operation_sequence": headers.operation_sequence,
                            "retry": retry,
                        },
                    )

            return ChunkReceipt(
                **headers.model_dump(), **self.identity.model_dump(), chunk_id=chunk_id, durable=True,
            )

    def _read_checked(self, key: str, length: int, digest: str) -> bytes:
        state, data = self._check_file(self._path(key), length, digest)
        self._set_state(key, state)
        if state == "missing":
            self.log_event(
                "worker.store",
                "WARNING",
                "CHUNK_READ_FAULT",
                f"Read check on {self.identity.worker_id} failed: chunk {key} is missing",
                chunk_id=key,
                details={"outcome": "missing"},
            )
            raise APIError(404, "chunk_missing", "Chunk file is missing")
        if state == "corrupt":
            self.log_event(
                "worker.store",
                "WARNING",
                "CHUNK_READ_FAULT",
                f"Read check on {self.identity.worker_id} failed: chunk {key} is corrupt (SHA-256 or length mismatch)",
                chunk_id=key,
                details={"outcome": "corrupt", "expected_sha256": digest, "expected_length": length},
            )
            raise APIError(409, "chunk_corrupt", "Chunk file failed length or checksum validation")
        return data

    def get(self, chunk_id: UUID, headers: ChunkReadHeaders) -> bytes:
        key = str(chunk_id)
        with self._access():
            row = self._placement(key)
            if row is None or row["state"] in {"pending_delete", "retired"}:
                raise APIError(404, "chunk_missing", "Chunk is not stored")
            if (row["generation"], row["length_bytes"], row["expected_sha256"]) != (
                str(headers.generation), headers.length_bytes, headers.sha256,
            ):
                raise APIError(409, "identity_conflict", "Read expectations do not match the catalog")
            if row["state"] == "pending_put":
                raise APIError(503, "storage_unavailable", "Chunk publication is incomplete")
            data = self._read_checked(key, headers.length_bytes, headers.sha256)
            self.log_event(
                "worker.store",
                "INFO",
                "CHUNK_GET_SERVED",
                f"Served verified chunk {key} ({headers.length_bytes} bytes) from {self.identity.worker_id}",
                object_id=row["object_id"],
                chunk_id=key,
                details={"length_bytes": headers.length_bytes, "sha256": headers.sha256},
            )
            return data

    def delete(self, chunk_id: UUID, headers: MutationHeaders) -> None:
        key = str(chunk_id)
        with self._access():
            row = self._placement(key)
            retry = self._check_mutation(key, headers, "delete", row)
            if not retry:
                self._begin(key, headers, "delete", None, None)
            if not retry or row["state"] != "retired":
                self._retire(key)
                self.log_event(
                    "worker.store",
                    "INFO",
                    "CHUNK_RETIRED",
                    f"Retired chunk {key} (object {headers.object_id}, op_seq={headers.operation_sequence}) on {self.identity.worker_id}",
                    object_id=headers.object_id,
                    chunk_id=key,
                    details={"operation_sequence": headers.operation_sequence},
                )

    def tombstone(self, object_id: UUID, headers: TombstoneRequest) -> TombstoneReceipt:
        key = str(object_id), str(headers.generation)
        operation_id, sequence = str(headers.operation_id), headers.operation_sequence
        operation = (*key, operation_id, headers.controller_epoch, sequence)
        with self._access():
            previous = self._tombstone_operations(operation_id, sequence)
            if previous and (len(previous) != 1 or tuple(previous[0]) != operation):
                raise APIError(409, "operation_conflict", "Tombstone identity was already used")
            fence = self._db.execute(
                "SELECT * FROM object_tombstones WHERE object_id = ? AND generation = ?", key,
            ).fetchone()
            if not previous:
                if self._db.execute(
                    "SELECT 1 FROM operations WHERE operation_id = ? OR operation_sequence = ?",
                    (operation_id, sequence),
                ).fetchone() is not None:
                    raise APIError(409, "operation_conflict", "Mutation identity was already used")
                if fence is not None and (
                    headers.controller_epoch <= fence["controller_epoch"] or sequence <= fence["operation_sequence"]
                ):
                    raise APIError(409, "operation_conflict", "Tombstone reissue must advance the epoch and sequence")
                # A terminal intent remains authoritative across controller boots.
                # A worker that was offline may see it for the first time after rejoin.
                with self._db:
                    self._advance_epoch(headers.controller_epoch)
                    if fence is not None:
                        self._db.execute(
                            """INSERT INTO tombstone_history
                               SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
                               FROM object_tombstones WHERE object_id = ? AND generation = ?""",
                            key,
                        )
                    self._db.execute(
                        """INSERT INTO object_tombstones
                           (object_id, generation, operation_id, controller_epoch, operation_sequence)
                           VALUES (?, ?, ?, ?, ?)
                           ON CONFLICT(object_id, generation) DO UPDATE SET
                               operation_id = excluded.operation_id,
                               controller_epoch = excluded.controller_epoch,
                               operation_sequence = excluded.operation_sequence""",
                        operation,
                    )
                    if fence is None:
                        self._db.execute("""DELETE FROM scan_faults WHERE chunk_id IN
                            (SELECT chunk_id FROM placements WHERE object_id=? AND generation=?)""", key)
                        self._db.execute(
                            """UPDATE placements SET state = 'retired'
                               WHERE object_id = ? AND generation = ?""",
                            key,
                        )
            if fence is None or not fence["cleanup_complete"]:
                self._finish_tombstone(*key)
                self.log_event(
                    "worker.store",
                    "INFO",
                    "TOMBSTONE_APPLIED",
                    f"Applied tombstone cleanup for object {object_id} on {self.identity.worker_id} (op_seq={sequence})",
                    object_id=object_id,
                    details={"generation": str(headers.generation), "operation_sequence": sequence},
                )
            return TombstoneReceipt(
                object_id=object_id, **headers.model_dump(), **self.identity.model_dump(),
                cleanup_complete=True,
            )

    def inventory(self) -> WorkerInventory:
        with self._access():
            rows = self._db.execute(
                """SELECT * FROM placements WHERE state NOT IN ('pending_delete', 'retired')
                   ORDER BY chunk_id""",
            )
            chunks = []
            for row in rows:
                state = row["state"]
                if state == "pending_put":
                    state = "suspect"
                else:
                    try:
                        if self._path(row["chunk_id"]).stat().st_size != row["length_bytes"]:
                            state = "corrupt"
                    except FileNotFoundError:
                        state = "missing"
                chunks.append(InventoryChunk(
                    object_id=row["object_id"], generation=row["generation"], chunk_id=row["chunk_id"],
                    length_bytes=row["length_bytes"], expected_sha256=row["expected_sha256"],
                    state=state, operation_sequence=row["operation_sequence"],
                    last_verified_at=row["last_verified_at"],
                ))
            return WorkerInventory(**self.identity.model_dump(), chunks=chunks)
