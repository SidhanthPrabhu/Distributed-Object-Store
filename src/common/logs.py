"""Console logging setup, log formatting, and direct SQLite log viewer."""

import argparse
import json
import logging
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

LOG_NAMESPACES = ("controller", "worker", "common")
LEVEL_MAP = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


class UTCFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def configure_logging(level: int = logging.INFO) -> None:
    """Attach a stdout handler to object-store loggers once so events are always visible."""
    formatter = UTCFormatter("[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s")
    for namespace in LOG_NAMESPACES:
        log = logging.getLogger(namespace)
        log.setLevel(level)
        if not any(getattr(h, "_object_store_handler", False) for h in log.handlers):
            handler = logging.StreamHandler(sys.stdout)
            handler.setLevel(level)
            handler.setFormatter(formatter)
            handler._object_store_handler = True  # type: ignore[attr-defined]
            log.addHandler(handler)
            log.propagate = False


def emit_console(component: str, level: str, event_type: str, message: str) -> None:
    """Emit a formatted log line to stdout immediately."""
    configure_logging()
    log = logging.getLogger(component)
    log.log(LEVEL_MAP.get(level.upper(), logging.INFO), "%s | %s", event_type, message)


def format_log_entry(entry: dict) -> str:
    ts = entry.get("timestamp", "")
    level = entry.get("level", "INFO")
    component = entry.get("component", "")
    event_type = entry.get("event_type", "")
    message = entry.get("message", "")
    tags = []
    if entry.get("worker_id"):
        tags.append(f"worker={entry['worker_id']}")
    if entry.get("source_worker_id"):
        tags.append(f"src={entry['source_worker_id']}")
    if entry.get("destination_worker_id"):
        tags.append(f"dst={entry['destination_worker_id']}")
    if entry.get("object_id"):
        tags.append(f"obj={entry['object_id']}")
    if entry.get("chunk_id"):
        tags.append(f"chunk={entry['chunk_id']}")
    suffix = f" ({', '.join(tags)})" if tags else ""
    log_id = entry.get("log_id")
    prefix = f"#{log_id} " if log_id is not None else ""
    return f"{prefix}[{ts}] [{level:<7}] [{component}] {event_type}: {message}{suffix}"


def format_logs_text(entries: list[dict]) -> str:
    if not entries:
        return "No log entries found."
    return "\n".join(format_log_entry(entry) for entry in entries)


def format_repair_entry(entry: dict) -> str:
    rid = entry.get("repair_id", "")
    ts = entry.get("repaired_at", "")
    cid = entry.get("chunk_id", "")
    oid = entry.get("object_id", "")
    src = entry.get("source_worker_id") or "local-recovery"
    dst = entry.get("destination_worker_id", "")
    reason = entry.get("reason", "")
    seq = entry.get("operation_sequence", "")
    return (
        f"#{rid} [{ts}] CHUNK REPAIRED: chunk={cid} object={oid} "
        f"destination={dst} source={src} reason={reason} op_seq={seq}"
    )


def format_repairs_text(entries: list[dict]) -> str:
    if not entries:
        return "No repair records found."
    return "\n".join(format_repair_entry(entry) for entry in entries)


def read_sqlite_logs(
    db_path: Path,
    *,
    limit: int = 100,
    level: str | None = None,
    event_type: str | None = None,
    object_id: str | None = None,
    chunk_id: str | None = None,
    worker_id: str | None = None,
    component: str | None = None,
) -> list[dict]:
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as db:
        db.row_factory = sqlite3.Row
        cols = {row[1] for row in db.execute("PRAGMA table_info(event_logs)")}
        if not cols:
            return []
        clauses = []
        params: list = []
        if level:
            clauses.append("level = ?")
            params.append(level.upper())
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type)
        if object_id and "object_id" in cols:
            clauses.append("object_id = ?")
            params.append(object_id)
        if chunk_id and "chunk_id" in cols:
            clauses.append("chunk_id = ?")
            params.append(chunk_id)
        if component and "component" in cols:
            clauses.append("component LIKE ?")
            params.append(f"%{component}%")
        if worker_id:
            if "source_worker_id" in cols and "destination_worker_id" in cols and "worker_id" in cols:
                clauses.append("(worker_id = ? OR source_worker_id = ? OR destination_worker_id = ?)")
                params.extend([worker_id, worker_id, worker_id])
            elif "worker_id" in cols:
                clauses.append("worker_id = ?")
                params.append(worker_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 10_000)))
        rows = db.execute(
            f"SELECT * FROM event_logs {where} ORDER BY log_id DESC LIMIT ?",
            params,
        ).fetchall()
        result = []
        for row in reversed(rows):
            item = dict(row)
            if isinstance(item.get("details"), str):
                try:
                    item["details"] = json.loads(item["details"])
                except ValueError:
                    pass
            result.append(item)
        return result


def read_sqlite_repairs(
    db_path: Path,
    *,
    limit: int = 100,
    object_id: str | None = None,
    chunk_id: str | None = None,
    worker_id: str | None = None,
) -> list[dict]:
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as db:
        db.row_factory = sqlite3.Row
        cols = {row[1] for row in db.execute("PRAGMA table_info(chunk_repairs)")}
        if not cols:
            return []
        clauses = []
        params: list = []
        if object_id:
            clauses.append("object_id = ?")
            params.append(object_id)
        if chunk_id:
            clauses.append("chunk_id = ?")
            params.append(chunk_id)
        if worker_id:
            clauses.append("(source_worker_id = ? OR destination_worker_id = ?)")
            params.extend([worker_id, worker_id])
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 10_000)))
        rows = db.execute(
            f"SELECT * FROM chunk_repairs {where} ORDER BY repair_id DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(row) for row in reversed(rows)]


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(
        prog="python -m common.logs",
        description="Inspect and print SQLite event logs or repair records directly from a controller or worker DB.",
    )
    cli.add_argument(
        "--db",
        type=Path,
        default=Path(".local-data/controller/metadata.sqlite3"),
        help="Path to controller metadata.sqlite3 or worker catalog.sqlite3",
    )
    cli.add_argument("--repairs", action="store_true", help="Show chunk_repairs table instead of event_logs")
    cli.add_argument("--limit", type=int, default=100, help="Maximum number of entries to show (default: 100)")
    cli.add_argument("--level", help="Filter logs by level (INFO, WARNING, ERROR)")
    cli.add_argument("--event-type", help="Filter logs by event_type (e.g. CHUNK_REPAIRED)")
    cli.add_argument("--object-id", help="Filter by object_id")
    cli.add_argument("--chunk-id", help="Filter by chunk_id")
    cli.add_argument("--worker", help="Filter by worker_id")
    cli.add_argument("--component", help="Filter by component substring")
    cli.add_argument("--format", choices=("text", "json"), default="text", help="Output format (default: text)")
    args = cli.parse_args(argv)
    if not args.db.exists():
        print(f"Error: database not found at {args.db}", file=sys.stderr)
        return 1
    try:
        if args.repairs:
            rows = read_sqlite_repairs(
                args.db,
                limit=args.limit,
                object_id=args.object_id,
                chunk_id=args.chunk_id,
                worker_id=args.worker,
            )
            print(json.dumps({"count": len(rows), "repairs": rows}, indent=2) if args.format == "json" else format_repairs_text(rows))
        else:
            rows = read_sqlite_logs(
                args.db,
                limit=args.limit,
                level=args.level,
                event_type=args.event_type,
                object_id=args.object_id,
                chunk_id=args.chunk_id,
                worker_id=args.worker,
                component=args.component,
            )
            print(json.dumps({"count": len(rows), "logs": rows}, indent=2) if args.format == "json" else format_logs_text(rows))
    except sqlite3.Error as exc:
        print(f"Error reading SQLite logs: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
