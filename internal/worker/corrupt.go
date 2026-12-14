package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"course-distributed-object-store/internal/common"
)

func logFaultInjection(cfg WorkerConfig, objectID, chunkID uuid.UUID, expectedSHA256, corruptedSHA256 string) {
	dbPath := filepath.Join(cfg.DataDir, "catalog.sqlite3")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout = 5000"); err != nil {
		return
	}
	rows, err := conn.QueryContext(ctx, "SELECT name FROM pragma_table_info('event_logs')")
	if err != nil {
		return
	}
	hasCols := rows.Next()
	_ = rows.Close()
	if !hasCols {
		return
	}

	ts := common.SQLiteNow()
	msg := fmt.Sprintf(
		"FAULT INJECTED on %s: flipped bit in chunk %s (object %s, expected=%s..., corrupted=%s...)",
		cfg.WorkerID, chunkID, objectID, expectedSHA256[:12], corruptedSHA256[:12],
	)
	detailsBytes, err := json.Marshal(map[string]any{
		"expected_sha256":  expectedSHA256,
		"corrupted_sha256": corruptedSHA256,
	})
	if err != nil {
		return
	}

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return
	}
	if _, err := conn.ExecContext(
		ctx,
		`INSERT INTO event_logs (
			timestamp, level, component, event_type, message,
			object_id, chunk_id, worker_id, details
		) VALUES (?,?,?,?,?,?,?,?,?)`,
		ts,
		"WARNING",
		"worker.corrupt",
		"FAULT_INJECTED",
		msg,
		objectID.String(),
		chunkID.String(),
		cfg.WorkerID,
		string(detailsBytes),
	); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return
	}
	_, _ = conn.ExecContext(ctx, "COMMIT")
}

// CorruptChunk flips one bit in the first byte of a valid local chunk file for fault-injection demos.
func CorruptChunk(cfg WorkerConfig, objectID, chunkID uuid.UUID) (map[string]any, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	catalogPath := filepath.Join(cfg.DataDir, "catalog.sqlite3")
	db, err := common.OpenReadOnly(catalogPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	var dbWorkerID string
	workerErr := db.QueryRow("SELECT worker_id FROM worker WHERE singleton=1").Scan(&dbWorkerID)
	if workerErr != nil && !errors.Is(workerErr, sql.ErrNoRows) {
		return nil, workerErr
	}
	var length int64
	var expected string
	rowErr := db.QueryRow(
		"SELECT length_bytes, expected_sha256 FROM placements WHERE object_id=? AND chunk_id=? AND state='valid'",
		objectID.String(), chunkID.String(),
	).Scan(&length, &expected)
	if rowErr != nil && !errors.Is(rowErr, sql.ErrNoRows) {
		return nil, rowErr
	}
	if workerErr != nil || dbWorkerID != cfg.WorkerID || rowErr != nil {
		return nil, errors.New("The selected object and chunk are not a valid local placement")
	}
	if !(0 < length && length <= cfg.ChunkSizeBytes) {
		return nil, errors.New("Chunk size is outside the worker limit")
	}

	chunkPath := filepath.Join(cfg.DataDir, "chunks", chunkID.String()+".bin")
	file, err := os.OpenFile(chunkPath, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, length+1))
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if int64(len(data)) != length || common.HexSHA256(data) != expected {
		_ = file.Close()
		return nil, errors.New("The selected file already fails its trusted checksum")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, err
	}
	changed := []byte{data[0] ^ 1}
	if _, err := file.Write(changed); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}

	data[0] = changed[0]
	corrupted := common.HexSHA256(data)

	logFaultInjection(cfg, objectID, chunkID, expected, corrupted)
	return map[string]any{
		"object_id":        objectID.String(),
		"chunk_id":         chunkID.String(),
		"worker_id":        cfg.WorkerID,
		"expected_sha256":  expected,
		"corrupted_sha256": corrupted,
	}, nil
}
