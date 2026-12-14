package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"course-distributed-object-store/internal/common"
)

const workerSchema = `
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
`

func syncDirectory(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

type consoleEvent struct {
	component string
	level     string
	eventType string
	message   string
}

func emitConsoleEvents(events []consoleEvent) {
	for _, ev := range events {
		common.EmitConsole(ev.component, ev.level, ev.eventType, ev.message)
	}
}

type logOptions struct {
	objectID *string
	chunkID  *string
	details  map[string]any
}

// LogOption configures optional fields on ChunkStore.LogEvent.
type LogOption func(*logOptions)

// WithObjectID attaches an object UUID to the event log entry.
func WithObjectID(id uuid.UUID) LogOption {
	s := id.String()
	return func(o *logOptions) { o.objectID = &s }
}

// WithChunkID attaches a chunk UUID to the event log entry.
func WithChunkID(id uuid.UUID) LogOption {
	s := id.String()
	return func(o *logOptions) { o.chunkID = &s }
}

// WithDetails attaches structured JSON details to the event log entry.
func WithDetails(details map[string]any) LogOption {
	return func(o *logOptions) { o.details = details }
}

type placementRow struct {
	chunkID           string
	objectID          string
	generation        string
	lengthBytes       sql.NullInt64
	expectedSHA256    sql.NullString
	operationSequence int64
	state             string
	lastVerifiedAt    sql.NullString
}

type operationRow struct {
	operationSequence int64
	operationID       string
	controllerEpoch   int64
	chunkID           string
	kind              string
}

type tombstoneOpRow struct {
	objectID          string
	generation        string
	operationID       string
	controllerEpoch   int64
	operationSequence int64
}

// ChunkStore manages durable local chunk placements and SQLite metadata for one worker.
type ChunkStore struct {
	mu           sync.Mutex
	closed       bool
	db           *sql.DB
	conn         *sql.Conn
	identity     common.WorkerIdentity
	maxLength    int64
	chunksDir    string
	scanDegraded atomic.Bool

	// Injectable hooks for crash-recovery tests.
	beginFn       func(chunkID string, headers common.MutationHeaders, kind string, length *int64, digest *string) error
	publishFn     func(chunkID string) error
	setStateFn    func(chunkID, state string) error
	retireFn      func(chunkID string) error
	removeFilesFn func(chunkID string) error
}

// NewChunkStore opens or initializes a durable worker volume and recovers pending state.
func NewChunkStore(cfg WorkerConfig) (*ChunkStore, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	chunksDir := filepath.Join(cfg.DataDir, "chunks")
	if err := os.MkdirAll(chunksDir, 0o755); err != nil {
		return nil, err
	}
	dbPath := filepath.Join(cfg.DataDir, "catalog.sqlite3")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &ChunkStore{
		db:        db,
		conn:      conn,
		maxLength: cfg.ChunkSizeBytes,
		chunksDir: chunksDir,
	}
	s.beginFn = s.defaultBeginLocked
	s.publishFn = s.defaultPublishLocked
	s.setStateFn = s.defaultSetStateLocked
	s.retireFn = s.defaultRetireLocked
	s.removeFilesFn = s.defaultRemoveFilesLocked

	cleanup := func() {
		s.closed = true
		_ = conn.Close()
		_ = db.Close()
	}

	for _, pragma := range []string{
		"PRAGMA busy_timeout = 5000",
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
		"PRAGMA foreign_keys = ON",
	} {
		if _, err := conn.ExecContext(ctx, pragma); err != nil {
			cleanup()
			return nil, err
		}
	}
	if _, err := conn.ExecContext(ctx, workerSchema); err != nil {
		cleanup()
		return nil, err
	}
	if err := s.withTxLocked(func() error {
		_, err := conn.ExecContext(
			ctx,
			"INSERT OR IGNORE INTO worker VALUES (1, ?, ?, 0)",
			cfg.WorkerID,
			uuid.New().String(),
		)
		return err
	}); err != nil {
		cleanup()
		return nil, err
	}

	var rowWorkerID, rowStorageID string
	if err := conn.QueryRowContext(
		ctx, "SELECT worker_id, storage_id FROM worker WHERE singleton = 1",
	).Scan(&rowWorkerID, &rowStorageID); err != nil {
		cleanup()
		return nil, err
	}
	if rowWorkerID != cfg.WorkerID {
		cleanup()
		return nil, errors.New("The worker volume belongs to a different worker")
	}
	storageUUID, err := uuid.Parse(rowStorageID)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("invalid persisted storage_id: %w", err)
	}
	s.identity = common.WorkerIdentity{
		WorkerID:  cfg.WorkerID,
		StorageID: storageUUID,
		BootID:    uuid.New(),
	}
	if err := syncDirectory(cfg.DataDir); err != nil {
		cleanup()
		return nil, err
	}
	if err := syncDirectory(filepath.Dir(cfg.DataDir)); err != nil {
		cleanup()
		return nil, err
	}
	if err := s.recoverTombstonesLocked(); err != nil {
		cleanup()
		return nil, err
	}
	if err := s.recoverLocked(); err != nil {
		cleanup()
		return nil, err
	}

	s.LogEvent(
		"worker.store",
		"INFO",
		"WORKER_STARTED",
		fmt.Sprintf("Worker %s store initialized (storage_id=%s, boot_id=%s)", cfg.WorkerID, storageUUID, s.identity.BootID),
		WithDetails(map[string]any{
			"storage_id": storageUUID.String(),
			"boot_id":    s.identity.BootID.String(),
		}),
	)
	return s, nil
}

// Identity returns the worker's identity for this boot.
func (s *ChunkStore) Identity() common.WorkerIdentity {
	return s.identity
}

// ScanDegraded reports whether the most recent background scan failed to persist state.
func (s *ChunkStore) ScanDegraded() bool {
	return s.scanDegraded.Load()
}

// SetScanDegraded updates the degraded flag for background scanning.
func (s *ChunkStore) SetScanDegraded(v bool) {
	s.scanDegraded.Store(v)
}

// Close closes the underlying SQLite connection and database.
func (s *ChunkStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err1 := s.conn.Close()
	err2 := s.db.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

func mapStorageErr(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := common.AsAPIError(err); ok {
		return err
	}
	log.Printf("Worker storage operation failed: %v", err)
	return common.NewAPIError(http.StatusServiceUnavailable, "storage_unavailable", "Worker storage operation failed")
}

func (s *ChunkStore) withTxLocked(fn func() error) error {
	ctx := context.Background()
	if _, err := s.conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = s.conn.ExecContext(ctx, "ROLLBACK")
		}
	}()
	if err := fn(); err != nil {
		return err
	}
	if _, err := s.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

// LogEvent persists a structured event log row and emits it to console output.
func (s *ChunkStore) LogEvent(component, level, eventType, message string, opts ...LogOption) int64 {
	var o logOptions
	for _, opt := range opts {
		opt(&o)
	}
	ts := common.SQLiteNow()
	levelNorm := strings.ToUpper(level)
	detailsMap := o.details
	if detailsMap == nil {
		detailsMap = map[string]any{}
	}
	payloadBytes, err := json.Marshal(detailsMap)
	if err != nil {
		payloadBytes = []byte("{}")
	}

	s.mu.Lock()
	logID := s.logEventLocked(ts, levelNorm, component, eventType, message, o.objectID, o.chunkID, string(payloadBytes))
	s.mu.Unlock()

	common.EmitConsole(component, levelNorm, eventType, message)
	return logID
}

func (s *ChunkStore) logEventLocked(
	ts, levelNorm, component, eventType, message string,
	objectID, chunkID *string,
	payload string,
) int64 {
	if s.closed {
		return -1
	}
	var objArg, chunkArg any
	if objectID != nil {
		objArg = *objectID
	}
	if chunkID != nil {
		chunkArg = *chunkID
	}
	var logID int64 = -1
	err := s.withTxLocked(func() error {
		res, err := s.conn.ExecContext(
			context.Background(),
			`INSERT INTO event_logs (
				timestamp, level, component, event_type, message,
				object_id, chunk_id, worker_id, details
			) VALUES (?,?,?,?,?,?,?,?,?)`,
			ts,
			levelNorm,
			component,
			eventType,
			message,
			objArg,
			chunkArg,
			s.identity.WorkerID,
			payload,
		)
		if err != nil {
			return err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		logID = id
		return nil
	})
	if err != nil {
		log.Printf("Failed to persist worker log entry (%s): %v", eventType, err)
		return -1
	}
	return logID
}

func (s *ChunkStore) queueEventLocked(
	events *[]consoleEvent,
	component, level, eventType, message string,
	objectID, chunkID *string,
	details map[string]any,
) {
	ts := common.SQLiteNow()
	levelNorm := strings.ToUpper(level)
	if details == nil {
		details = map[string]any{}
	}
	payloadBytes, err := json.Marshal(details)
	if err != nil {
		payloadBytes = []byte("{}")
	}
	s.logEventLocked(ts, levelNorm, component, eventType, message, objectID, chunkID, string(payloadBytes))
	*events = append(*events, consoleEvent{
		component: component,
		level:     levelNorm,
		eventType: eventType,
		message:   message,
	})
}

// QueryLogs returns event_logs rows ordered chronologically (oldest of the matched limit first).
func (s *ChunkStore) QueryLogs(f common.LogFilter) ([]map[string]any, error) {
	if f.Limit == 0 {
		f.Limit = 100
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, mapStorageErr(errors.New("store closed"))
	}
	rows, err := common.QueryEventLogs(context.Background(), s.conn, f, common.WorkerEventLogCols)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return rows, nil
}

func (s *ChunkStore) chunkPath(chunkID string) string {
	return filepath.Join(s.chunksDir, chunkID+".bin")
}

func (s *ChunkStore) stagePath(chunkID string) string {
	return filepath.Join(s.chunksDir, chunkID+".stage")
}

const placementSelectSQL = `SELECT chunk_id, object_id, generation, length_bytes, expected_sha256,
	operation_sequence, state, last_verified_at FROM placements `

func scanPlacement(scan func(dest ...any) error) (placementRow, error) {
	var r placementRow
	err := scan(
		&r.chunkID,
		&r.objectID,
		&r.generation,
		&r.lengthBytes,
		&r.expectedSHA256,
		&r.operationSequence,
		&r.state,
		&r.lastVerifiedAt,
	)
	return r, err
}

func (s *ChunkStore) queryOnePlacementLocked(clause string, args ...any) (*placementRow, error) {
	r, err := scanPlacement(s.conn.QueryRowContext(context.Background(), placementSelectSQL+clause, args...).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *ChunkStore) queryPlacementsLocked(clause string, args ...any) ([]placementRow, error) {
	rows, err := s.conn.QueryContext(context.Background(), placementSelectSQL+clause, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []placementRow
	for rows.Next() {
		r, err := scanPlacement(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *ChunkStore) placementLocked(chunkID string) (*placementRow, error) {
	return s.queryOnePlacementLocked("WHERE chunk_id = ?", chunkID)
}

// FreeBytes returns the free disk space available on the chunks filesystem.
func (s *ChunkStore) FreeBytes() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, mapStorageErr(errors.New("store closed"))
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(s.chunksDir, &stat); err != nil {
		return 0, mapStorageErr(err)
	}
	if stat.Bsize <= 0 {
		return 0, nil
	}
	bsize := uint64(stat.Bsize)
	if stat.Bavail > math.MaxInt64/bsize {
		return math.MaxInt64, nil
	}
	return int64(stat.Bavail * bsize), nil
}

func (s *ChunkStore) checkEpochLocked(epoch int64) error {
	var current int64
	if err := s.conn.QueryRowContext(context.Background(), "SELECT controller_epoch FROM worker").Scan(&current); err != nil {
		return err
	}
	if epoch < current {
		return common.NewAPIError(http.StatusConflict, "stale_mutation", "Controller epoch has been superseded")
	}
	return nil
}

func (s *ChunkStore) advanceEpochLocked(epoch int64) error {
	_, err := s.conn.ExecContext(
		context.Background(),
		"UPDATE worker SET controller_epoch = ? WHERE controller_epoch < ?",
		epoch,
		epoch,
	)
	return err
}

// ObserveControllerEpoch fences old mutations as soon as the worker hears from a new controller boot.
func (s *ChunkStore) ObserveControllerEpoch(epoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return mapStorageErr(errors.New("store closed"))
	}
	err := s.withTxLocked(func() error {
		if err := s.checkEpochLocked(epoch); err != nil {
			return err
		}
		return s.advanceEpochLocked(epoch)
	})
	return mapStorageErr(err)
}

func (s *ChunkStore) tombstoneOperationsLocked(operationID string, sequence int64) ([]tombstoneOpRow, error) {
	rows, err := s.conn.QueryContext(
		context.Background(),
		`SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
		 FROM object_tombstones WHERE operation_id = ? OR operation_sequence = ?
		 UNION ALL
		 SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
		 FROM tombstone_history WHERE operation_id = ? OR operation_sequence = ?`,
		operationID, sequence, operationID, sequence,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []tombstoneOpRow
	for rows.Next() {
		var r tombstoneOpRow
		if err := rows.Scan(&r.objectID, &r.generation, &r.operationID, &r.controllerEpoch, &r.operationSequence); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *ChunkStore) checkMutationLocked(chunkID string, headers common.MutationHeaders, kind string, row *placementRow) (bool, error) {
	if err := s.checkEpochLocked(headers.ControllerEpoch); err != nil {
		return false, err
	}
	if row != nil {
		if headers.OperationSeq < row.operationSequence {
			return false, common.NewAPIError(http.StatusConflict, "stale_mutation", "Placement mutation has been superseded")
		}
		if row.objectID != headers.ObjectID.String() || row.generation != headers.Generation.String() {
			return false, common.NewAPIError(http.StatusConflict, "identity_conflict", "Chunk belongs to a different object generation")
		}
	}

	opID := headers.OperationID.String()
	tombOps, err := s.tombstoneOperationsLocked(opID, headers.OperationSeq)
	if err != nil {
		return false, err
	}
	if len(tombOps) > 0 {
		return false, common.NewAPIError(http.StatusConflict, "operation_conflict", "Mutation identity was already used")
	}

	rows, err := s.conn.QueryContext(
		context.Background(),
		`SELECT operation_sequence, operation_id, controller_epoch, chunk_id, kind
		 FROM operations WHERE operation_sequence = ? OR operation_id = ?`,
		headers.OperationSeq, opID,
	)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var prev []operationRow
	for rows.Next() {
		var r operationRow
		if err := rows.Scan(&r.operationSequence, &r.operationID, &r.controllerEpoch, &r.chunkID, &r.kind); err != nil {
			return false, err
		}
		prev = append(prev, r)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if len(prev) > 0 {
		if len(prev) != 1 ||
			prev[0].operationSequence != headers.OperationSeq ||
			prev[0].operationID != opID ||
			prev[0].controllerEpoch != headers.ControllerEpoch ||
			prev[0].chunkID != chunkID ||
			prev[0].kind != kind {
			return false, common.NewAPIError(http.StatusConflict, "operation_conflict", "Mutation identity was already used")
		}
		return true, nil
	}
	return false, nil
}

func (s *ChunkStore) defaultBeginLocked(chunkID string, headers common.MutationHeaders, kind string, length *int64, digest *string) error {
	return s.withTxLocked(func() error {
		if err := s.advanceEpochLocked(headers.ControllerEpoch); err != nil {
			return err
		}
		ctx := context.Background()
		if _, err := s.conn.ExecContext(
			ctx,
			"INSERT INTO operations VALUES (?, ?, ?, ?, ?)",
			headers.OperationSeq,
			headers.OperationID.String(),
			headers.ControllerEpoch,
			chunkID,
			kind,
		); err != nil {
			return err
		}
		var lenArg, digestArg any
		if length != nil {
			lenArg = *length
		}
		if digest != nil {
			digestArg = *digest
		}
		_, err := s.conn.ExecContext(
			ctx,
			`INSERT INTO placements VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
			 ON CONFLICT(chunk_id) DO UPDATE SET
			     length_bytes = coalesce(placements.length_bytes, excluded.length_bytes),
			     expected_sha256 = coalesce(placements.expected_sha256, excluded.expected_sha256),
			     operation_sequence = excluded.operation_sequence,
			     state = excluded.state`,
			chunkID,
			headers.ObjectID.String(),
			headers.Generation.String(),
			lenArg,
			digestArg,
			headers.OperationSeq,
			"pending_"+kind,
		)
		return err
	})
}

func (s *ChunkStore) defaultSetStateLocked(chunkID, state string) error {
	var verifiedAt any
	if state == "valid" {
		verifiedAt = common.SQLiteNow()
	}
	return s.withTxLocked(func() error {
		ctx := context.Background()
		if _, err := s.conn.ExecContext(
			ctx,
			`UPDATE placements SET state = ?,
			          last_verified_at = coalesce(?, last_verified_at) WHERE chunk_id = ?`,
			state, verifiedAt, chunkID,
		); err != nil {
			return err
		}
		if state == "valid" || state == "retired" {
			if _, err := s.conn.ExecContext(ctx, "DELETE FROM scan_faults WHERE chunk_id = ?", chunkID); err != nil {
				return err
			}
		}
		return nil
	})
}

// ScanOnce verifies one catalog placement and commits the cursor with any fault.
func (s *ChunkStore) ScanOnce() error {
	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return mapStorageErr(errors.New("store closed"))
	}

	ctx := context.Background()
	var cursor string
	if err := s.conn.QueryRowContext(ctx, "SELECT chunk_id FROM scan_cursor").Scan(&cursor); err != nil {
		return mapStorageErr(err)
	}

	const nextClause = `WHERE chunk_id > ?
		AND state IN ('valid', 'missing', 'corrupt') ORDER BY chunk_id LIMIT 1`

	row, err := s.queryOnePlacementLocked(nextClause, cursor)
	if err != nil {
		return mapStorageErr(err)
	}
	if row == nil {
		row, err = s.queryOnePlacementLocked(nextClause, "")
		if err != nil {
			return mapStorageErr(err)
		}
	}
	if row == nil {
		return nil
	}

	key := row.chunkID
	now := time.Now().UTC()
	nowSQLite := common.FormatSQLiteTime(now)
	state, _, err := checkFile(s.chunkPath(key), row.lengthBytes.Int64, row.expectedSHA256.String)
	if err != nil {
		state = "read_error"
	}
	previousState := row.state
	var newReportID string

	if err := s.withTxLocked(func() error {
		if state == "valid" {
			if _, err := s.conn.ExecContext(
				ctx,
				"UPDATE placements SET state='valid', last_verified_at=? WHERE chunk_id=?",
				nowSQLite, key,
			); err != nil {
				return err
			}
			if _, err := s.conn.ExecContext(ctx, "DELETE FROM scan_faults WHERE chunk_id=?", key); err != nil {
				return err
			}
		} else {
			if state != "read_error" {
				if _, err := s.conn.ExecContext(
					ctx, "UPDATE placements SET state=? WHERE chunk_id=?", state, key,
				); err != nil {
					return err
				}
			}
			var dummy int
			err := s.conn.QueryRowContext(ctx, "SELECT 1 FROM scan_faults WHERE chunk_id=?", key).Scan(&dummy)
			if errors.Is(err, sql.ErrNoRows) {
				chunkUUID, err := uuid.Parse(key)
				if err != nil {
					return err
				}
				objUUID, err := uuid.Parse(row.objectID)
				if err != nil {
					return err
				}
				genUUID, err := uuid.Parse(row.generation)
				if err != nil {
					return err
				}
				report := common.IntegrityReport{
					ReportID:   uuid.New(),
					ObjectID:   objUUID,
					Generation: genUUID,
					ChunkID:    chunkUUID,
					ObservedAt: common.NewUTCTime(now),
					Outcome:    state,
				}
				reportJSON, err := json.Marshal(report)
				if err != nil {
					return err
				}
				newReportID = report.ReportID.String()
				if _, err := s.conn.ExecContext(
					ctx,
					"INSERT INTO scan_faults VALUES (?,?,?,0)",
					key, newReportID, string(reportJSON),
				); err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
		}
		_, err := s.conn.ExecContext(ctx, "UPDATE scan_cursor SET chunk_id=? WHERE singleton=1", key)
		return err
	}); err != nil {
		return mapStorageErr(err)
	}

	if state != "valid" && newReportID != "" {
		objID := row.objectID
		s.queueEventLocked(
			&events,
			"worker.store",
			"WARNING",
			"SCAN_FAULT_DETECTED",
			fmt.Sprintf(
				"Background scan on %s detected %s chunk %s (object %s, report_id=%s)",
				s.identity.WorkerID, state, key, row.objectID, newReportID,
			),
			&objID,
			&key,
			map[string]any{
				"outcome":        state,
				"report_id":      newReportID,
				"previous_state": previousState,
			},
		)
	} else if state == "valid" && previousState != "valid" {
		objID := row.objectID
		s.queueEventLocked(
			&events,
			"worker.store",
			"INFO",
			"SCAN_RECOVERED",
			fmt.Sprintf(
				"Background scan on %s verified chunk %s is now valid (was %s)",
				s.identity.WorkerID, key, previousState,
			),
			&objID,
			&key,
			map[string]any{"previous_state": previousState},
		)
	}
	return nil
}

// IntegrityBatch returns up to 100 unacknowledged integrity reports and whether more exist or scanning is degraded.
func (s *ChunkStore) IntegrityBatch() ([]common.IntegrityReport, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, mapStorageErr(errors.New("store closed"))
	}
	rows, err := s.conn.QueryContext(
		context.Background(),
		"SELECT report FROM scan_faults WHERE acknowledged=0 ORDER BY chunk_id LIMIT 101",
	)
	if err != nil {
		return nil, false, mapStorageErr(err)
	}
	var rawReports []string
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			_ = rows.Close()
			return nil, false, mapStorageErr(err)
		}
		rawReports = append(rawReports, raw)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, false, mapStorageErr(err)
	}
	_ = rows.Close()

	more := len(rawReports) > 100 || s.scanDegraded.Load()
	if len(rawReports) > 100 {
		rawReports = rawReports[:100]
	}
	reports := make([]common.IntegrityReport, 0, len(rawReports))
	for _, raw := range rawReports {
		var r common.IntegrityReport
		if err := common.DecodeModel([]byte(raw), &r); err != nil {
			return nil, false, mapStorageErr(err)
		}
		reports = append(reports, r)
	}
	return reports, more, nil
}

// AcknowledgeReports marks the given integrity report IDs as acknowledged.
func (s *ChunkStore) AcknowledgeReports(ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return mapStorageErr(errors.New("store closed"))
	}
	err := s.withTxLocked(func() error {
		ctx := context.Background()
		for _, id := range ids {
			if _, err := s.conn.ExecContext(
				ctx,
				"UPDATE scan_faults SET acknowledged=1 WHERE report_id=?",
				id.String(),
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return mapStorageErr(err)
	}
	idStrs := make([]string, len(ids))
	for i, id := range ids {
		idStrs[i] = id.String()
	}
	s.queueEventLocked(
		&events,
		"worker.store",
		"INFO",
		"INTEGRITY_REPORT_ACKNOWLEDGED",
		fmt.Sprintf("Controller acknowledged %d integrity report(s) from %s", len(ids), s.identity.WorkerID),
		nil,
		nil,
		map[string]any{"report_ids": idStrs},
	)
	return nil
}

func checkFile(path string, length int64, digest string) (string, []byte, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "missing", nil, nil
		}
		return "", nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, length+1))
	if err != nil {
		return "", nil, err
	}
	if int64(len(data)) != length || common.HexSHA256(data) != digest {
		return "corrupt", nil, nil
	}
	return "valid", data, nil
}

func (s *ChunkStore) defaultPublishLocked(chunkID string) error {
	if err := os.Rename(s.stagePath(chunkID), s.chunkPath(chunkID)); err != nil {
		return err
	}
	if err := syncDirectory(s.chunksDir); err != nil {
		return err
	}
	return s.setStateFn(chunkID, "valid")
}

func (s *ChunkStore) defaultRemoveFilesLocked(chunkID string) error {
	if err := os.Remove(s.chunkPath(chunkID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(s.stagePath(chunkID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *ChunkStore) defaultRetireLocked(chunkID string) error {
	if err := s.removeFilesFn(chunkID); err != nil {
		return err
	}
	if err := syncDirectory(s.chunksDir); err != nil {
		return err
	}
	return s.setStateFn(chunkID, "retired")
}

func (s *ChunkStore) finishTombstoneLocked(objectID, generation string) error {
	ctx := context.Background()
	rows, err := s.conn.QueryContext(
		ctx,
		"SELECT chunk_id FROM placements WHERE object_id = ? AND generation = ?",
		objectID, generation,
	)
	if err != nil {
		return err
	}
	var chunkIDs []string
	for rows.Next() {
		var cid string
		if err := rows.Scan(&cid); err != nil {
			_ = rows.Close()
			return err
		}
		chunkIDs = append(chunkIDs, cid)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	for _, cid := range chunkIDs {
		if err := s.removeFilesFn(cid); err != nil {
			return err
		}
	}
	if err := syncDirectory(s.chunksDir); err != nil {
		return err
	}
	return s.withTxLocked(func() error {
		_, err := s.conn.ExecContext(
			ctx,
			`UPDATE object_tombstones SET cleanup_complete = 1
			 WHERE object_id = ? AND generation = ?`,
			objectID, generation,
		)
		return err
	})
}

func (s *ChunkStore) recoverTombstonesLocked() error {
	rows, err := s.conn.QueryContext(
		context.Background(),
		"SELECT object_id, generation FROM object_tombstones WHERE cleanup_complete = 0",
	)
	if err != nil {
		return err
	}
	type pair struct{ objectID, generation string }
	var pending []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.objectID, &p.generation); err != nil {
			_ = rows.Close()
			return err
		}
		pending = append(pending, p)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	for _, p := range pending {
		if err := s.finishTombstoneLocked(p.objectID, p.generation); err != nil {
			return err
		}
	}
	return nil
}

func (s *ChunkStore) recoverLocked() error {
	pending, err := s.queryPlacementsLocked("WHERE state IN ('pending_put', 'pending_delete')")
	if err != nil {
		return err
	}

	for _, row := range pending {
		cid := row.chunkID
		if row.state == "pending_delete" {
			if err := s.retireFn(cid); err != nil {
				return err
			}
			continue
		}
		if !row.lengthBytes.Valid || !row.expectedSHA256.Valid {
			continue
		}
		stageState, _, err := checkFile(s.stagePath(cid), row.lengthBytes.Int64, row.expectedSHA256.String)
		if err != nil {
			return err
		}
		if stageState == "valid" {
			if err := s.publishFn(cid); err != nil {
				return err
			}
			continue
		}
		binState, _, err := checkFile(s.chunkPath(cid), row.lengthBytes.Int64, row.expectedSHA256.String)
		if err != nil {
			return err
		}
		if binState == "valid" {
			// The previous process renamed the flushed stage before committing.
			if err := syncDirectory(s.chunksDir); err != nil {
				return err
			}
			if err := s.setStateFn(cid, "valid"); err != nil {
				return err
			}
		}
	}

	stages, err := filepath.Glob(filepath.Join(s.chunksDir, "*.stage"))
	if err != nil {
		return err
	}
	for _, stage := range stages {
		if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return syncDirectory(s.chunksDir)
}

func writeStageFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	serr := f.Sync()
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	if serr != nil {
		return serr
	}
	return cerr
}

// Put durably writes and verifies a chunk placement.
func (s *ChunkStore) Put(chunkID uuid.UUID, headers common.ChunkPutHeaders, data []byte) (common.ChunkReceipt, error) {
	if int64(len(data)) != headers.LengthBytes || int64(len(data)) > s.maxLength {
		return common.ChunkReceipt{}, common.NewAPIError(
			http.StatusBadRequest, "invalid_chunk_length", "Chunk body does not match the allowed length",
		)
	}
	if common.HexSHA256(data) != headers.SHA256 {
		return common.ChunkReceipt{}, common.NewAPIError(
			http.StatusBadRequest, "invalid_chunk_checksum", "Chunk body does not match the expected SHA-256",
		)
	}

	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	key := chunkID.String()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return common.ChunkReceipt{}, mapStorageErr(errors.New("store closed"))
	}

	var dummy int
	err := s.conn.QueryRowContext(
		context.Background(),
		"SELECT 1 FROM object_tombstones WHERE object_id = ? AND generation = ?",
		headers.ObjectID.String(), headers.Generation.String(),
	).Scan(&dummy)
	if err == nil {
		return common.ChunkReceipt{}, common.NewAPIError(
			http.StatusConflict, "object_tombstoned", "Object generation has been deleted",
		)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return common.ChunkReceipt{}, mapStorageErr(err)
	}

	row, err := s.placementLocked(key)
	if err != nil {
		return common.ChunkReceipt{}, mapStorageErr(err)
	}
	retry, err := s.checkMutationLocked(key, headers.MutationHeaders, "put", row)
	if err != nil {
		return common.ChunkReceipt{}, mapStorageErr(err)
	}
	if row != nil && row.expectedSHA256.Valid {
		if row.lengthBytes.Int64 != headers.LengthBytes || row.expectedSHA256.String != headers.SHA256 {
			return common.ChunkReceipt{}, common.NewAPIError(
				http.StatusConflict, "identity_conflict", "Chunk content identity cannot change",
			)
		}
	}

	previousState := ""
	if row != nil {
		previousState = row.state
	}
	if retry && row.state != "pending_put" {
		if _, err := s.readCheckedLocked(key, headers.LengthBytes, headers.SHA256, &events); err != nil {
			return common.ChunkReceipt{}, mapStorageErr(err)
		}
	} else {
		if !retry {
			lengthVal := headers.LengthBytes
			digestVal := headers.SHA256
			if err := s.beginFn(key, headers.MutationHeaders, "put", &lengthVal, &digestVal); err != nil {
				return common.ChunkReceipt{}, mapStorageErr(err)
			}
		}
		if err := writeStageFile(s.stagePath(key), data); err != nil {
			return common.ChunkReceipt{}, mapStorageErr(err)
		}
		if err := syncDirectory(s.chunksDir); err != nil {
			return common.ChunkReceipt{}, mapStorageErr(err)
		}
		if err := s.publishFn(key); err != nil {
			return common.ChunkReceipt{}, mapStorageErr(err)
		}
		objIDStr := headers.ObjectID.String()
		if previousState == "corrupt" || previousState == "missing" {
			s.queueEventLocked(
				&events,
				"worker.store",
				"INFO",
				"CHUNK_REPAIRED_ON_WORKER",
				fmt.Sprintf(
					"WORKER CHUNK REPAIRED: %s replaced %s chunk %s (object %s, %d bytes, op_seq=%d)",
					s.identity.WorkerID, previousState, key, headers.ObjectID, headers.LengthBytes, headers.OperationSeq,
				),
				&objIDStr,
				&key,
				map[string]any{
					"previous_state":     previousState,
					"length_bytes":       headers.LengthBytes,
					"sha256":             headers.SHA256,
					"operation_sequence": headers.OperationSeq,
				},
			)
		} else {
			s.queueEventLocked(
				&events,
				"worker.store",
				"INFO",
				"CHUNK_PUT_STORED",
				fmt.Sprintf(
					"Stored chunk %s (object %s, %d bytes, op_seq=%d) on %s",
					key, headers.ObjectID, headers.LengthBytes, headers.OperationSeq, s.identity.WorkerID,
				),
				&objIDStr,
				&key,
				map[string]any{
					"length_bytes":       headers.LengthBytes,
					"sha256":             headers.SHA256,
					"operation_sequence": headers.OperationSeq,
					"retry":              retry,
				},
			)
		}
	}

	return common.ChunkReceipt{
		ObjectID:        headers.ObjectID,
		Generation:      headers.Generation,
		OperationID:     headers.OperationID,
		ControllerEpoch: headers.ControllerEpoch,
		OperationSeq:    headers.OperationSeq,
		WorkerID:        s.identity.WorkerID,
		StorageID:       s.identity.StorageID,
		BootID:          s.identity.BootID,
		ChunkID:         chunkID,
		LengthBytes:     headers.LengthBytes,
		SHA256:          headers.SHA256,
		Durable:         true,
	}, nil
}

func (s *ChunkStore) readCheckedLocked(key string, length int64, digest string, events *[]consoleEvent) ([]byte, error) {
	state, data, err := checkFile(s.chunkPath(key), length, digest)
	if err != nil {
		return nil, err
	}
	if err := s.setStateFn(key, state); err != nil {
		return nil, err
	}
	if state == "missing" {
		s.queueEventLocked(
			events,
			"worker.store",
			"WARNING",
			"CHUNK_READ_FAULT",
			fmt.Sprintf("Read check on %s failed: chunk %s is missing", s.identity.WorkerID, key),
			nil,
			&key,
			map[string]any{"outcome": "missing"},
		)
		return nil, common.NewAPIError(http.StatusNotFound, "chunk_missing", "Chunk file is missing")
	}
	if state == "corrupt" {
		s.queueEventLocked(
			events,
			"worker.store",
			"WARNING",
			"CHUNK_READ_FAULT",
			fmt.Sprintf("Read check on %s failed: chunk %s is corrupt (SHA-256 or length mismatch)", s.identity.WorkerID, key),
			nil,
			&key,
			map[string]any{
				"outcome":         "corrupt",
				"expected_sha256": digest,
				"expected_length": length,
			},
		)
		return nil, common.NewAPIError(http.StatusConflict, "chunk_corrupt", "Chunk file failed length or checksum validation")
	}
	return data, nil
}

// Get verifies and returns the bytes of a stored chunk.
func (s *ChunkStore) Get(chunkID uuid.UUID, headers common.ChunkReadHeaders) ([]byte, error) {
	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	key := chunkID.String()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, mapStorageErr(errors.New("store closed"))
	}

	row, err := s.placementLocked(key)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	if row == nil || row.state == "pending_delete" || row.state == "retired" {
		return nil, common.NewAPIError(http.StatusNotFound, "chunk_missing", "Chunk is not stored")
	}
	if row.generation != headers.Generation.String() ||
		!row.lengthBytes.Valid || row.lengthBytes.Int64 != headers.LengthBytes ||
		!row.expectedSHA256.Valid || row.expectedSHA256.String != headers.SHA256 {
		return nil, common.NewAPIError(http.StatusConflict, "identity_conflict", "Read expectations do not match the catalog")
	}
	if row.state == "pending_put" {
		return nil, common.NewAPIError(http.StatusServiceUnavailable, "storage_unavailable", "Chunk publication is incomplete")
	}
	data, err := s.readCheckedLocked(key, headers.LengthBytes, headers.SHA256, &events)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	objID := row.objectID
	s.queueEventLocked(
		&events,
		"worker.store",
		"INFO",
		"CHUNK_GET_SERVED",
		fmt.Sprintf("Served verified chunk %s (%d bytes) from %s", key, headers.LengthBytes, s.identity.WorkerID),
		&objID,
		&key,
		map[string]any{"length_bytes": headers.LengthBytes, "sha256": headers.SHA256},
	)
	return data, nil
}

// Delete retires a chunk placement idempotently.
func (s *ChunkStore) Delete(chunkID uuid.UUID, headers common.MutationHeaders) error {
	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	key := chunkID.String()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return mapStorageErr(errors.New("store closed"))
	}

	row, err := s.placementLocked(key)
	if err != nil {
		return mapStorageErr(err)
	}
	retry, err := s.checkMutationLocked(key, headers, "delete", row)
	if err != nil {
		return mapStorageErr(err)
	}
	if !retry {
		if err := s.beginFn(key, headers, "delete", nil, nil); err != nil {
			return mapStorageErr(err)
		}
	}
	if !retry || (row != nil && row.state != "retired") {
		if err := s.retireFn(key); err != nil {
			return mapStorageErr(err)
		}
		objIDStr := headers.ObjectID.String()
		s.queueEventLocked(
			&events,
			"worker.store",
			"INFO",
			"CHUNK_RETIRED",
			fmt.Sprintf(
				"Retired chunk %s (object %s, op_seq=%d) on %s",
				key, headers.ObjectID, headers.OperationSeq, s.identity.WorkerID,
			),
			&objIDStr,
			&key,
			map[string]any{"operation_sequence": headers.OperationSeq},
		)
	}
	return nil
}

// Tombstone durably fences an object generation and removes all local chunks for it.
func (s *ChunkStore) Tombstone(objectID uuid.UUID, req common.TombstoneRequest) (common.TombstoneReceipt, error) {
	var events []consoleEvent
	defer func() {
		emitConsoleEvents(events)
	}()

	objStr := objectID.String()
	genStr := req.Generation.String()
	opIDStr := req.OperationID.String()
	seq := req.OperationSeq

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return common.TombstoneReceipt{}, mapStorageErr(errors.New("store closed"))
	}

	previous, err := s.tombstoneOperationsLocked(opIDStr, seq)
	if err != nil {
		return common.TombstoneReceipt{}, mapStorageErr(err)
	}
	if len(previous) > 0 {
		if len(previous) != 1 ||
			previous[0].objectID != objStr ||
			previous[0].generation != genStr ||
			previous[0].operationID != opIDStr ||
			previous[0].controllerEpoch != req.ControllerEpoch ||
			previous[0].operationSequence != seq {
			return common.TombstoneReceipt{}, common.NewAPIError(
				http.StatusConflict, "operation_conflict", "Tombstone identity was already used",
			)
		}
	}

	ctx := context.Background()
	var fenceEpoch, fenceSeq int64
	var fenceCleanupInt int
	fenceExists := true
	err = s.conn.QueryRowContext(
		ctx,
		`SELECT controller_epoch, operation_sequence, cleanup_complete
		 FROM object_tombstones WHERE object_id = ? AND generation = ?`,
		objStr, genStr,
	).Scan(&fenceEpoch, &fenceSeq, &fenceCleanupInt)
	if errors.Is(err, sql.ErrNoRows) {
		fenceExists = false
	} else if err != nil {
		return common.TombstoneReceipt{}, mapStorageErr(err)
	}

	if len(previous) == 0 {
		var dummy int
		err := s.conn.QueryRowContext(
			ctx,
			"SELECT 1 FROM operations WHERE operation_id = ? OR operation_sequence = ?",
			opIDStr, seq,
		).Scan(&dummy)
		if err == nil {
			return common.TombstoneReceipt{}, common.NewAPIError(
				http.StatusConflict, "operation_conflict", "Mutation identity was already used",
			)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return common.TombstoneReceipt{}, mapStorageErr(err)
		}
		if fenceExists && (req.ControllerEpoch <= fenceEpoch || seq <= fenceSeq) {
			return common.TombstoneReceipt{}, common.NewAPIError(
				http.StatusConflict, "operation_conflict", "Tombstone reissue must advance the epoch and sequence",
			)
		}

		// A terminal intent remains authoritative across controller boots.
		// A worker that was offline may see it for the first time after rejoin.
		if err := s.withTxLocked(func() error {
			if err := s.advanceEpochLocked(req.ControllerEpoch); err != nil {
				return err
			}
			if fenceExists {
				if _, err := s.conn.ExecContext(
					ctx,
					`INSERT INTO tombstone_history
					 SELECT object_id, generation, operation_id, controller_epoch, operation_sequence
					 FROM object_tombstones WHERE object_id = ? AND generation = ?`,
					objStr, genStr,
				); err != nil {
					return err
				}
			}
			if _, err := s.conn.ExecContext(
				ctx,
				`INSERT INTO object_tombstones
				 (object_id, generation, operation_id, controller_epoch, operation_sequence)
				 VALUES (?, ?, ?, ?, ?)
				 ON CONFLICT(object_id, generation) DO UPDATE SET
				     operation_id = excluded.operation_id,
				     controller_epoch = excluded.controller_epoch,
				     operation_sequence = excluded.operation_sequence`,
				objStr, genStr, opIDStr, req.ControllerEpoch, seq,
			); err != nil {
				return err
			}
			if !fenceExists {
				if _, err := s.conn.ExecContext(
					ctx,
					`DELETE FROM scan_faults WHERE chunk_id IN
					 (SELECT chunk_id FROM placements WHERE object_id=? AND generation=?)`,
					objStr, genStr,
				); err != nil {
					return err
				}
				if _, err := s.conn.ExecContext(
					ctx,
					"UPDATE placements SET state = 'retired' WHERE object_id = ? AND generation = ?",
					objStr, genStr,
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return common.TombstoneReceipt{}, mapStorageErr(err)
		}
	}

	if !fenceExists || fenceCleanupInt == 0 {
		if err := s.finishTombstoneLocked(objStr, genStr); err != nil {
			return common.TombstoneReceipt{}, mapStorageErr(err)
		}
		s.queueEventLocked(
			&events,
			"worker.store",
			"INFO",
			"TOMBSTONE_APPLIED",
			fmt.Sprintf("Applied tombstone cleanup for object %s on %s (op_seq=%d)", objectID, s.identity.WorkerID, seq),
			&objStr,
			nil,
			map[string]any{"generation": genStr, "operation_sequence": seq},
		)
	}

	return common.TombstoneReceipt{
		ObjectID:        objectID,
		Generation:      req.Generation,
		OperationID:     req.OperationID,
		ControllerEpoch: req.ControllerEpoch,
		OperationSeq:    req.OperationSeq,
		WorkerID:        s.identity.WorkerID,
		StorageID:       s.identity.StorageID,
		BootID:          s.identity.BootID,
		CleanupComplete: true,
	}, nil
}

// Inventory returns the worker's current non-retired chunk inventory.
func (s *ChunkStore) Inventory() (common.WorkerInventory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return common.WorkerInventory{}, mapStorageErr(errors.New("store closed"))
	}
	placementRows, err := s.queryPlacementsLocked("WHERE state NOT IN ('pending_delete', 'retired') ORDER BY chunk_id")
	if err != nil {
		return common.WorkerInventory{}, mapStorageErr(err)
	}

	chunks := make([]common.InventoryChunk, 0, len(placementRows))
	for _, r := range placementRows {
		state := r.state
		if state == "pending_put" {
			state = "suspect"
		} else {
			info, err := os.Stat(s.chunkPath(r.chunkID))
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					state = "missing"
				} else {
					return common.WorkerInventory{}, mapStorageErr(err)
				}
			} else if info.Size() != r.lengthBytes.Int64 {
				state = "corrupt"
			}
		}

		objUUID, err := uuid.Parse(r.objectID)
		if err != nil {
			return common.WorkerInventory{}, mapStorageErr(err)
		}
		genUUID, err := uuid.Parse(r.generation)
		if err != nil {
			return common.WorkerInventory{}, mapStorageErr(err)
		}
		chunkUUID, err := uuid.Parse(r.chunkID)
		if err != nil {
			return common.WorkerInventory{}, mapStorageErr(err)
		}
		var lastVerified *common.UTCTime
		if r.lastVerifiedAt.Valid && r.lastVerifiedAt.String != "" {
			parsed, err := common.ParseUTCTime(r.lastVerifiedAt.String)
			if err != nil {
				return common.WorkerInventory{}, mapStorageErr(err)
			}
			lastVerified = &parsed
		}
		chunks = append(chunks, common.InventoryChunk{
			ObjectID:       objUUID,
			Generation:     genUUID,
			ChunkID:        chunkUUID,
			LengthBytes:    r.lengthBytes.Int64,
			ExpectedSHA256: r.expectedSHA256.String,
			State:          state,
			OperationSeq:   r.operationSequence,
			LastVerifiedAt: lastVerified,
		})
	}
	return common.WorkerInventory{
		WorkerID:  s.identity.WorkerID,
		StorageID: s.identity.StorageID,
		BootID:    s.identity.BootID,
		Chunks:    chunks,
	}, nil
}
