"""Verify SQLite event logs, repair notifications, and download chunk provenance."""

import json
from datetime import datetime, timezone
from hashlib import sha256
from uuid import UUID, uuid4

import httpx
from fastapi.testclient import TestClient

from client.cli import main as cli_main
from common.logs import main as logs_cli_main
from test_object_path import put, register_all, running, workers  # noqa: F401
from test_repair import beat, lose_worker2, run_repair
from worker.app import create_app as create_worker_app
from worker.config import WorkerConfig
from worker.corrupt import corrupt_chunk


def test_corruption_repair_logs_and_download_proves_repaired_chunk_used(tmp_path, workers):
    with running(tmp_path, workers) as (client, app, _):
        register_all(client, app, workers)
        obj = put(client, b"repaired-data-check").json()
        oid = obj["object_id"]
        cid = obj["chunks"][0]["chunk_id"]
        # Corrupt worker2 (the second replica alphabetically) to verify download
        # explicitly selects and confirms the repaired copy on worker2.
        report = {
            "report_id": str(uuid4()),
            "object_id": oid,
            "generation": obj["generation"],
            "chunk_id": cid,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "outcome": "corrupt",
        }
        workers.get_modes["worker2", cid] = "corrupt"
        beat(client, workers.identities["worker2"], reports=[report])
        client.portal.call(app.state.transfers.maintenance_once)

        # Clear injected read mode right before repair writes clean bytes back to worker2.
        workers.get_modes.pop(("worker2", cid), None)
        run_repair(client, app)

        # Admin status exposes recent_repairs with human-readable message.
        status = client.get("/api/v1/admin/status").json()
        assert len(status["recent_repairs"]) == 1
        repair_entry = status["recent_repairs"][0]
        assert repair_entry["chunk_id"] == cid
        assert repair_entry["destination_worker_id"] == "worker2"
        assert repair_entry["source_worker_id"] == "worker1"
        assert "was repaired from worker1" in repair_entry["message"]

        # Admin repairs endpoint lists the durable SQLite chunk_repairs record.
        repairs_resp = client.get("/api/v1/admin/repairs", params={"chunk_id": cid}).json()
        assert repairs_resp["count"] == 1
        assert repairs_resp["repairs"][0]["destination_worker_id"] == "worker2"

        # Download prefers the repaired copy on worker2 and reports provenance headers.
        dl = client.get(f"/api/v1/objects/{oid}")
        assert dl.status_code == 200
        assert dl.content == b"repaired-data-check"
        assert dl.headers["X-Download-Used-Repaired-Chunk"] == "true"
        assert "REPAIRED chunk" in dl.headers["X-Download-Summary"]
        assert "worker2" in dl.headers["X-Download-Summary"]
        sources = json.loads(dl.headers["X-Download-Chunk-Sources"])
        assert len(sources) == 1
        assert sources[0]["chunk_id"] == cid
        assert sources[0]["worker_id"] == "worker2"
        assert sources[0]["repaired"] is True
        assert sources[0]["repaired_from"] == "worker1"
        assert sources[0]["repair_reason"] is not None

        # Controller SQLite event_logs contain the full audit trail.
        logs_resp = client.get("/api/v1/admin/logs", params={"object_id": oid, "limit": 200}).json()
        event_types = [entry["event_type"] for entry in logs_resp["logs"]]
        assert "UPLOAD_STARTED" in event_types
        assert "UPLOAD_PUBLISHED" in event_types
        assert "INTEGRITY_REPORT_RECEIVED" in event_types
        assert "REPAIR_STARTED" in event_types
        assert "CHUNK_REPAIRED" in event_types
        assert "WORKER_REPAIRED" in event_types
        assert "DOWNLOAD_STARTED" in event_types
        assert "DOWNLOAD_CHUNK_READ" in event_types
        assert "DOWNLOAD_COMPLETED" in event_types

        # Filtering by event_type works cleanly.
        repaired_logs = client.get("/api/v1/admin/logs", params={"event_type": "CHUNK_REPAIRED"}).json()
        assert repaired_logs["count"] == 1
        assert "CHUNK REPAIRED" in repaired_logs["logs"][0]["message"]
        assert repaired_logs["logs"][0]["destination_worker_id"] == "worker2"
        assert repaired_logs["logs"][0]["source_worker_id"] == "worker1"


def test_outage_repair_and_offline_sqlite_log_viewer(tmp_path, workers, capsys):
    db_path = tmp_path / "metadata.sqlite3"
    with running(tmp_path, workers) as (client, app, now):
        register_all(client, app, workers)
        obj = put(client, b"outage-test").json()
        oid = obj["object_id"]
        cid = obj["chunks"][0]["chunk_id"]
        lose_worker2(client, app, now, workers)
        run_repair(client, app)

        dl = client.get(f"/api/v1/objects/{oid}")
        assert dl.status_code == 200
        assert dl.headers["X-Download-Used-Repaired-Chunk"] == "true"
        sources = json.loads(dl.headers["X-Download-Chunk-Sources"])
        assert sources[0]["worker_id"] == "worker3"
        assert sources[0]["repaired"] is True
        assert sources[0]["repaired_from"] == "worker1"
        assert sources[0]["repair_reason"] == "worker_outage"

    # Controller is now stopped; direct offline SQLite viewer can still read and print all logs & repairs.
    assert logs_cli_main(["--db", str(db_path), "--event-type", "CHUNK_REPAIRED"]) == 0
    out = capsys.readouterr().out
    assert "CHUNK_REPAIRED" in out
    assert cid in out
    assert "worker3" in out

    assert logs_cli_main(["--db", str(db_path), "--repairs", "--format", "json"]) == 0
    repairs_json = json.loads(capsys.readouterr().out)
    assert repairs_json["count"] == 1
    assert repairs_json["repairs"][0]["destination_worker_id"] == "worker3"


def test_worker_sqlite_logs_record_fault_injection_scan_and_repair(tmp_path):
    cfg = WorkerConfig(worker_id="worker1", data_dir=tmp_path / "worker1")
    worker_app = create_worker_app(cfg)
    data = b"worker-integrity-bytes"
    digest = sha256(data).hexdigest()
    oid, gen, cid = str(uuid4()), str(uuid4()), str(uuid4())
    with TestClient(worker_app) as client:
        put_headers = {
            "Content-Type": "application/octet-stream",
            "X-Object-ID": oid,
            "X-Object-Generation": gen,
            "X-Operation-ID": str(uuid4()),
            "X-Controller-Epoch": "1",
            "X-Operation-Sequence": "1",
            "X-Chunk-SHA256": digest,
            "X-Chunk-Length": str(len(data)),
        }
        assert client.put(f"/internal/chunks/{cid}", content=data, headers=put_headers).status_code == 200

        # Flip a bit using worker.corrupt and trigger background scan.
        corrupt_chunk(cfg, UUID(oid), UUID(cid))
        worker_app.state.store.scan_once()

        # Repair the chunk on the worker with a higher sequence.
        repair_headers = {**put_headers, "X-Operation-ID": str(uuid4()), "X-Operation-Sequence": "2"}
        assert client.put(f"/internal/chunks/{cid}", content=data, headers=repair_headers).status_code == 200

        logs_resp = client.get("/internal/workers/worker1/logs", params={"limit": 100})
        assert logs_resp.status_code == 200
        events = [row["event_type"] for row in logs_resp.json()["logs"]]
        assert "WORKER_STARTED" in events
        assert "CHUNK_PUT_STORED" in events
        assert "FAULT_INJECTED" in events
        assert "SCAN_FAULT_DETECTED" in events
        assert "CHUNK_REPAIRED_ON_WORKER" in events


def test_client_cli_logs_repairs_and_download_provenance(tmp_path, capsys):
    data = b"verified-bytes"
    digest = sha256(data).hexdigest()
    oid, cid = str(uuid4()), str(uuid4())
    chunk_sources = [{
        "ordinal": 0,
        "chunk_id": cid,
        "worker_id": "worker1",
        "repaired": True,
        "repaired_from": "worker2",
        "repaired_at": "2026-12-14T12:00:00+00:00",
        "repair_reason": "corrupt",
        "available_locations": ["worker1", "worker2"],
    }]
    logs_payload = {
        "count": 1,
        "logs": [{
            "log_id": 42,
            "timestamp": "2026-12-14T12:00:00+00:00",
            "level": "INFO",
            "component": "controller.repair",
            "event_type": "CHUNK_REPAIRED",
            "message": f"CHUNK REPAIRED: chunk {cid} on worker1 repaired from worker2",
            "object_id": oid,
            "chunk_id": cid,
            "worker_id": "worker1",
            "source_worker_id": "worker2",
            "destination_worker_id": "worker1",
            "details": {},
        }],
    }
    repairs_payload = {
        "count": 1,
        "repairs": [{
            "repair_id": 1,
            "chunk_id": cid,
            "object_id": oid,
            "source_worker_id": "worker2",
            "destination_worker_id": "worker1",
            "operation_id": str(uuid4()),
            "operation_sequence": 5,
            "reason": "corrupt",
            "repaired_at": "2026-12-14T12:00:00+00:00",
            "message": f"Chunk {cid} on worker1 was repaired from worker2",
        }],
    }

    def exchange(request):
        if request.url.path == f"/api/v1/objects/{oid}":
            return httpx.Response(
                200,
                content=data,
                headers={
                    "Content-Length": str(len(data)),
                    "X-Download-Used-Repaired-Chunk": "true",
                    "X-Download-Log-ID": "43",
                    "X-Download-Summary": f"Built using 1/1 REPAIRED chunk(s): chunk 0 ({cid}) from worker1",
                    "X-Download-Chunk-Sources": json.dumps(chunk_sources),
                },
            )
        if request.url.path == "/api/v1/admin/logs":
            assert request.url.params.get("event_type") == "CHUNK_REPAIRED"
            return httpx.Response(200, json=logs_payload)
        if request.url.path == "/api/v1/admin/repairs":
            return httpx.Response(200, json=repairs_payload)
        raise AssertionError(f"Unexpected {request.method} {request.url}")

    transport = httpx.MockTransport(exchange)
    out_file = tmp_path / "dl.bin"
    assert cli_main(["download", oid, str(out_file), "--sha256", digest], transport=transport) == 0
    dl_out = json.loads(capsys.readouterr().out)
    assert dl_out["used_repaired_chunks"] is True
    assert "REPAIRED chunk" in dl_out["message"]
    assert dl_out["download_log_id"] == 43
    assert dl_out["chunk_sources"] == chunk_sources

    assert cli_main(["logs", "--event-type", "CHUNK_REPAIRED"], transport=transport) == 0
    text_logs = capsys.readouterr().out
    assert "CHUNK_REPAIRED" in text_logs and cid in text_logs

    assert cli_main(["logs", "--event-type", "CHUNK_REPAIRED", "--format", "json"], transport=transport) == 0
    assert json.loads(capsys.readouterr().out) == logs_payload

    assert cli_main(["repairs"], transport=transport) == 0
    text_repairs = capsys.readouterr().out
    assert "CHUNK REPAIRED" in text_repairs and "worker1" in text_repairs
