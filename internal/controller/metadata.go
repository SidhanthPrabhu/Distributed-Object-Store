package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"course-distributed-object-store/internal/common"
)

const controllerSchema = `
CREATE TABLE IF NOT EXISTS counters (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    epoch INTEGER NOT NULL, sequence INTEGER NOT NULL
);
INSERT OR IGNORE INTO counters VALUES (1, 0, 0);
CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY, storage_id TEXT NOT NULL UNIQUE,
    boot_id TEXT NOT NULL, last_heartbeat_at TEXT, free_bytes INTEGER,
    state TEXT NOT NULL DEFAULT 'RECONCILING'
);
CREATE TABLE IF NOT EXISTS worker_boots (
    worker_id TEXT NOT NULL REFERENCES workers(worker_id), boot_id TEXT NOT NULL,
    PRIMARY KEY (worker_id, boot_id)
);
CREATE TABLE IF NOT EXISTS objects (
    object_id TEXT PRIMARY KEY, generation TEXT NOT NULL,
    name TEXT NOT NULL, size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    content_type TEXT NOT NULL, created_at TEXT NOT NULL, modified_at TEXT NOT NULL,
    sha256 TEXT NOT NULL, chunk_size_bytes INTEGER NOT NULL,
    metadata_revision INTEGER NOT NULL, custom_metadata TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('UPLOADING','ACTIVE','DELETING','DELETED','ABORTED')),
    UNIQUE (object_id, generation)
);
CREATE TABLE IF NOT EXISTS chunks (
    chunk_id TEXT PRIMARY KEY, object_id TEXT NOT NULL REFERENCES objects(object_id),
    ordinal INTEGER NOT NULL, size_bytes INTEGER NOT NULL CHECK (size_bytes > 0),
    sha256 TEXT NOT NULL, UNIQUE (object_id, ordinal)
);
CREATE TABLE IF NOT EXISTS operations (
    operation_id TEXT PRIMARY KEY, operation_sequence INTEGER NOT NULL UNIQUE,
    controller_epoch INTEGER NOT NULL,
    object_id TEXT NOT NULL REFERENCES objects(object_id), generation TEXT NOT NULL,
    chunk_id TEXT REFERENCES chunks(chunk_id), worker_id TEXT REFERENCES workers(worker_id),
    storage_id TEXT, boot_id TEXT, length_bytes INTEGER, sha256 TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('PUT','TOMBSTONE')),
    state TEXT NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','DONE'))
);
CREATE TABLE IF NOT EXISTS replicas (
    chunk_id TEXT NOT NULL REFERENCES chunks(chunk_id),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    operation_id TEXT NOT NULL REFERENCES operations(operation_id),
    receipt TEXT NOT NULL, PRIMARY KEY (chunk_id, worker_id)
);
CREATE TABLE IF NOT EXISTS tombstones (
    object_id TEXT PRIMARY KEY REFERENCES objects(object_id), generation TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES operations(operation_id), created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cleanup (
    object_id TEXT NOT NULL REFERENCES tombstones(object_id), worker_id TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0,1)),
    PRIMARY KEY (object_id, worker_id)
);
CREATE TABLE IF NOT EXISTS integrity_reports (
    report_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    storage_id TEXT NOT NULL, chunk_id TEXT NOT NULL, report TEXT NOT NULL,
    pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0,1))
);
CREATE INDEX IF NOT EXISTS pending_operations ON operations(state);
CREATE INDEX IF NOT EXISTS object_chunks ON chunks(object_id, ordinal);
CREATE TABLE IF NOT EXISTS repair_writes (
    chunk_id TEXT NOT NULL REFERENCES chunks(chunk_id),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    operation_id TEXT NOT NULL REFERENCES operations(operation_id),
    PRIMARY KEY (chunk_id, worker_id)
);
CREATE TABLE IF NOT EXISTS replica_retirements (
    chunk_id TEXT NOT NULL REFERENCES chunks(chunk_id),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id),
    placement_id TEXT NOT NULL REFERENCES operations(operation_id),
    operation_id TEXT NOT NULL UNIQUE, operation_sequence INTEGER NOT NULL UNIQUE,
    controller_epoch INTEGER NOT NULL, storage_id TEXT NOT NULL, boot_id TEXT NOT NULL,
    PRIMARY KEY (chunk_id, worker_id)
);
CREATE TABLE IF NOT EXISTS placement_faults (
    chunk_id TEXT NOT NULL REFERENCES chunks(chunk_id),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id), reason TEXT NOT NULL,
    PRIMARY KEY (chunk_id, worker_id)
);
CREATE TABLE IF NOT EXISTS placement_rotation (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1), cursor INTEGER NOT NULL
);
INSERT OR IGNORE INTO placement_rotation VALUES (1, 0);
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
    source_worker_id TEXT,
    destination_worker_id TEXT,
    details TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS event_logs_timestamp ON event_logs(timestamp DESC, log_id DESC);
CREATE INDEX IF NOT EXISTS event_logs_event_type ON event_logs(event_type);
CREATE INDEX IF NOT EXISTS event_logs_chunk_id ON event_logs(chunk_id);
CREATE INDEX IF NOT EXISTS event_logs_object_id ON event_logs(object_id);
CREATE INDEX IF NOT EXISTS event_logs_worker_id ON event_logs(worker_id);
CREATE TABLE IF NOT EXISTS chunk_repairs (
    repair_id INTEGER PRIMARY KEY AUTOINCREMENT,
    chunk_id TEXT NOT NULL,
    object_id TEXT NOT NULL,
    source_worker_id TEXT,
    destination_worker_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    operation_sequence INTEGER NOT NULL,
    reason TEXT NOT NULL,
    repaired_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS chunk_repairs_lookup ON chunk_repairs(chunk_id, destination_worker_id, repair_id DESC);
CREATE INDEX IF NOT EXISTS chunk_repairs_object ON chunk_repairs(object_id, repair_id DESC);
`

// PlacementKey identifies a (chunk_id, worker_id) pair.
type PlacementKey struct {
	ChunkID  string
	WorkerID string
}

// LogEventOptions carries optional structured fields for MetadataStore.LogEvent.
type LogEventOptions struct {
	ObjectID            string
	ChunkID             string
	WorkerID            string
	SourceWorkerID      string
	DestinationWorkerID string
	Details             map[string]any
}

type objectRecord struct {
	ObjectID         string
	Generation       string
	Name             string
	SizeBytes        int64
	ContentType      string
	CreatedAt        string
	ModifiedAt       string
	SHA256           string
	ChunkSizeBytes   int64
	MetadataRevision int64
	CustomMetadata   string
	State            string
}

func conflictErr(code, message string) *common.APIError {
	return common.NewAPIError(409, code, message)
}

func encodeJSONNoEscape(v any) (string, error) {
	if v == nil {
		return "{}", nil
	}
	b, err := common.CompactJSON(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// MetadataStore persists controller state, placement intents, and event logs in SQLite.
type MetadataStore struct {
	mu     sync.Mutex
	db     *sql.DB
	conn   *sql.Conn
	closed bool
	epoch  int64
}

// NewMetadataStore opens or initializes the SQLite controller metadata store and bumps the epoch.
func NewMetadataStore(path string) (*MetadataStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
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

	store := &MetadataStore{db: db, conn: conn}
	cleanup := true
	defer func() {
		if cleanup {
			_ = store.Close()
		}
	}()

	pragmas := []string{
		"PRAGMA foreign_keys = ON",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
	}
	for _, p := range pragmas {
		if _, err := conn.ExecContext(ctx, p); err != nil {
			return nil, err
		}
	}

	var version int
	if err := conn.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return nil, err
	}
	if version != 0 && version != 1 && version != 2 && version != 3 {
		return nil, errors.New("Unsupported controller schema version")
	}

	schemaScript := "BEGIN IMMEDIATE;\n" + controllerSchema + "\nPRAGMA user_version = 3;\nCOMMIT;"
	if _, err := conn.ExecContext(ctx, schemaScript); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return nil, err
	}

	if err := store.WithTx(func(c *sql.Conn) error {
		if _, err := c.ExecContext(ctx, "UPDATE counters SET epoch = epoch + 1 WHERE singleton = 1"); err != nil {
			return err
		}
		if err := c.QueryRowContext(ctx, "SELECT epoch FROM counters").Scan(&store.epoch); err != nil {
			return err
		}
		// A persisted timestamp never proves reachability in a new process.
		if _, err := c.ExecContext(ctx, "UPDATE workers SET state = 'RECONCILING'"); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}

	cleanup = false
	if _, err := store.LogEvent(
		"controller.metadata",
		"INFO",
		"CONTROLLER_STARTED",
		fmt.Sprintf("Controller metadata store initialized (epoch=%d)", store.epoch),
		LogEventOptions{
			Details: map[string]any{"epoch": store.epoch, "database_path": path},
		},
	); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

// Epoch returns the monotonic controller epoch for this process.
func (s *MetadataStore) Epoch() int64 {
	return s.epoch
}

// Close closes the underlying SQLite connection and database handle.
func (s *MetadataStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if s.conn != nil {
		err = s.conn.Close()
	}
	if s.db != nil {
		if dbErr := s.db.Close(); err == nil {
			err = dbErr
		}
	}
	return err
}

// Closed reports whether the store has been closed.
func (s *MetadataStore) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// WithTx runs fn inside an IMMEDIATE SQLite transaction under the store mutex.
func (s *MetadataStore) WithTx(fn func(*sql.Conn) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withTxLocked(fn)
}

func (s *MetadataStore) withTxLocked(fn func(*sql.Conn) error) error {
	if s.closed {
		return errors.New("database is closed")
	}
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
	if err := fn(s.conn); err != nil {
		return err
	}
	if _, err := s.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

// Ping verifies database connectivity.
func (s *MetadataStore) Ping() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("database is closed")
	}
	var one int
	return s.conn.QueryRowContext(context.Background(), "SELECT 1").Scan(&one)
}

func getObjectLocked(conn *sql.Conn, objectID uuid.UUID) (objectRecord, error) {
	var rec objectRecord
	err := conn.QueryRowContext(
		context.Background(),
		`SELECT object_id, generation, name, size_bytes, content_type, created_at, modified_at,
		        sha256, chunk_size_bytes, metadata_revision, custom_metadata, state
		 FROM objects WHERE object_id = ?`,
		objectID.String(),
	).Scan(
		&rec.ObjectID, &rec.Generation, &rec.Name, &rec.SizeBytes, &rec.ContentType,
		&rec.CreatedAt, &rec.ModifiedAt, &rec.SHA256, &rec.ChunkSizeBytes,
		&rec.MetadataRevision, &rec.CustomMetadata, &rec.State,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return objectRecord{}, common.NewAPIError(404, "object_not_found", "Object not found")
	}
	return rec, err
}

// CreateUpload persists a new UPLOADING object and its chunk definitions.
func (s *MetadataStore) CreateUpload(manifest common.ObjectMetadata) error {
	for _, c := range manifest.Chunks {
		if len(c.Locations) > 0 {
			return errors.New("New uploads cannot assert existing placements")
		}
	}
	customMap := manifest.CustomMetadata
	if customMap == nil {
		customMap = map[string]any{}
	}
	customJSON, err := encodeJSONNoEscape(customMap)
	if err != nil {
		return err
	}

	return s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		var exists int
		err := conn.QueryRowContext(ctx, "SELECT 1 FROM objects WHERE object_id = ?", manifest.ObjectID.String()).Scan(&exists)
		if err == nil {
			return conflictErr("identity_conflict", "Object identity already exists")
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		for _, c := range manifest.Chunks {
			err := conn.QueryRowContext(ctx, "SELECT 1 FROM chunks WHERE chunk_id = ?", c.ChunkID.String()).Scan(&exists)
			if err == nil {
				return conflictErr("identity_conflict", "Chunk identity already exists")
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}

		if _, err := conn.ExecContext(
			ctx,
			"INSERT INTO objects VALUES (?,?,?,?,?,?,?,?,?,?,?, 'UPLOADING')",
			manifest.ObjectID.String(),
			manifest.Generation.String(),
			manifest.Name,
			manifest.SizeBytes,
			manifest.ContentType,
			common.FormatSQLiteTime(manifest.CreatedAt.Time),
			common.FormatSQLiteTime(manifest.ModifiedAt.Time),
			manifest.Checksum.Value,
			manifest.ChunkSizeBytes,
			manifest.MetadataRevision,
			customJSON,
		); err != nil {
			return err
		}

		for _, c := range manifest.Chunks {
			if _, err := conn.ExecContext(
				ctx,
				"INSERT INTO chunks VALUES (?,?,?,?,?)",
				c.ChunkID.String(),
				manifest.ObjectID.String(),
				c.Ordinal,
				c.SizeBytes,
				c.SHA256,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetManifest returns the consistent object manifest snapshot.
func (s *MetadataStore) GetManifest(objectID uuid.UUID, includeHidden bool) (common.ObjectMetadata, error) {
	var manifest common.ObjectMetadata
	err := s.WithTx(func(conn *sql.Conn) error {
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		if !includeHidden && obj.State != "ACTIVE" {
			return common.NewAPIError(404, "object_not_found", "Object not found")
		}
		manifest, err = manifestLocked(conn, obj)
		return err
	})
	return manifest, err
}

func manifestLocked(conn *sql.Conn, obj objectRecord) (common.ObjectMetadata, error) {
	ctx := context.Background()
	type chunkRow struct {
		chunkID   string
		ordinal   int64
		sizeBytes int64
		sha256    string
	}
	rows, err := conn.QueryContext(ctx, "SELECT chunk_id, ordinal, size_bytes, sha256 FROM chunks WHERE object_id = ? ORDER BY ordinal", obj.ObjectID)
	if err != nil {
		return common.ObjectMetadata{}, err
	}
	var rawChunks []chunkRow
	for rows.Next() {
		var cr chunkRow
		if err := rows.Scan(&cr.chunkID, &cr.ordinal, &cr.sizeBytes, &cr.sha256); err != nil {
			rows.Close()
			return common.ObjectMetadata{}, err
		}
		rawChunks = append(rawChunks, cr)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return common.ObjectMetadata{}, err
	}
	rows.Close()

	chunks := make([]common.ChunkMetadata, 0, len(rawChunks))
	for _, rc := range rawChunks {
		locRows, err := conn.QueryContext(ctx, "SELECT worker_id FROM replicas WHERE chunk_id = ? ORDER BY worker_id", rc.chunkID)
		if err != nil {
			return common.ObjectMetadata{}, err
		}
		locs := []string{}
		for locRows.Next() {
			var wid string
			if err := locRows.Scan(&wid); err != nil {
				locRows.Close()
				return common.ObjectMetadata{}, err
			}
			locs = append(locs, wid)
		}
		if err := locRows.Err(); err != nil {
			locRows.Close()
			return common.ObjectMetadata{}, err
		}
		locRows.Close()

		cid, err := uuid.Parse(rc.chunkID)
		if err != nil {
			return common.ObjectMetadata{}, err
		}
		chunks = append(chunks, common.ChunkMetadata{
			ChunkID:   cid,
			Ordinal:   rc.ordinal,
			SizeBytes: rc.sizeBytes,
			SHA256:    rc.sha256,
			Locations: locs,
		})
	}

	oid, err := uuid.Parse(obj.ObjectID)
	if err != nil {
		return common.ObjectMetadata{}, err
	}
	gen, err := uuid.Parse(obj.Generation)
	if err != nil {
		return common.ObjectMetadata{}, err
	}
	createdAt, err := common.ParseUTCTime(obj.CreatedAt)
	if err != nil {
		return common.ObjectMetadata{}, err
	}
	modifiedAt, err := common.ParseUTCTime(obj.ModifiedAt)
	if err != nil {
		return common.ObjectMetadata{}, err
	}
	custom, err := common.ParseCustomMetadata([]byte(obj.CustomMetadata))
	if err != nil {
		return common.ObjectMetadata{}, err
	}

	return common.ObjectMetadata{
		ObjectID:         oid,
		Name:             obj.Name,
		SizeBytes:        obj.SizeBytes,
		ContentType:      obj.ContentType,
		Generation:       gen,
		CreatedAt:        createdAt,
		ModifiedAt:       modifiedAt,
		Checksum:         common.Checksum{Algorithm: "sha256", Value: obj.SHA256},
		ChunkSizeBytes:   obj.ChunkSizeBytes,
		ChunkCount:       int64(len(chunks)),
		MetadataRevision: obj.MetadataRevision,
		CustomMetadata:   custom,
		Chunks:           chunks,
	}, nil
}

// PatchMetadata merges custom metadata updates and increments metadata_revision.
func (s *MetadataStore) PatchMetadata(objectID uuid.UUID, updates map[string]any) (common.ObjectMetadata, error) {
	var result common.ObjectMetadata
	err := s.WithTx(func(conn *sql.Conn) error {
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		if obj.State != "ACTIVE" {
			return common.NewAPIError(404, "object_not_found", "Object not found")
		}
		if obj.MetadataRevision == math.MaxInt64 {
			return conflictErr("metadata_revision_exhausted", "Metadata revision limit reached")
		}
		custom, err := common.ParseCustomMetadata([]byte(obj.CustomMetadata))
		if err != nil {
			return err
		}
		for k, v := range updates {
			custom[k] = v
		}
		prevModified, err := common.ParseUTCTime(obj.ModifiedAt)
		if err != nil {
			return err
		}
		// Keep modification time advancing even if the wall clock moves back.
		modified := common.Now().Time
		minNext := prevModified.Time.Add(time.Microsecond)
		if minNext.After(modified) {
			modified = minNext
		}
		encoded, err := encodeJSONNoEscape(custom)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(
			context.Background(),
			`UPDATE objects SET custom_metadata=?, modified_at=?,
			 metadata_revision=metadata_revision+1 WHERE object_id=?`,
			encoded,
			common.FormatSQLiteTime(modified),
			objectID.String(),
		); err != nil {
			return err
		}
		updatedObj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		result, err = manifestLocked(conn, updatedObj)
		return err
	})
	if err != nil {
		return common.ObjectMetadata{}, err
	}

	keys := make([]string, 0, len(updates))
	for k := range updates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	_, _ = s.LogEvent(
		"controller.metadata",
		"INFO",
		"METADATA_PATCHED",
		fmt.Sprintf("Updated metadata for object %s (revision=%d, keys=%s)", objectID, result.MetadataRevision, common.PyStrList(keys)),
		LogEventOptions{
			ObjectID: objectID.String(),
			Details: map[string]any{
				"metadata_revision": result.MetadataRevision,
				"updated_keys":      keys,
			},
		},
	)
	return result, nil
}

// ListObjects returns summaries of all ACTIVE objects.
func (s *MetadataStore) ListObjects() ([]common.ObjectSummary, error) {
	result := []common.ObjectSummary{}
	err := s.WithTx(func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			context.Background(),
			`SELECT object_id, name, size_bytes, content_type FROM objects
			 WHERE state='ACTIVE' ORDER BY created_at, object_id`,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var oidStr, name, contentType string
			var sizeBytes int64
			if err := rows.Scan(&oidStr, &name, &sizeBytes, &contentType); err != nil {
				return err
			}
			oid, err := uuid.Parse(oidStr)
			if err != nil {
				return err
			}
			result = append(result, common.ObjectSummary{
				ObjectID:    oid,
				Name:        name,
				SizeBytes:   sizeBytes,
				ContentType: contentType,
			})
		}
		return rows.Err()
	})
	return result, err
}

// ObjectState returns the persisted lifecycle state of objectID.
func (s *MetadataStore) ObjectState(objectID uuid.UUID) (string, error) {
	var state string
	err := s.WithTx(func(conn *sql.Conn) error {
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		state = obj.State
		return nil
	})
	return state, err
}

// Register persists worker storage/boot identity binding.
func (s *MetadataStore) Register(identity common.WorkerRegistration) error {
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		var workerStorageID, workerBootID string
		workerErr := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id = ?", identity.WorkerID).Scan(&workerStorageID, &workerBootID)
		if workerErr != nil && !errors.Is(workerErr, sql.ErrNoRows) {
			return workerErr
		}
		hasWorker := workerErr == nil

		var ownerWorkerID string
		ownerErr := conn.QueryRowContext(ctx, "SELECT worker_id FROM workers WHERE storage_id = ?", identity.StorageID.String()).Scan(&ownerWorkerID)
		if ownerErr != nil && !errors.Is(ownerErr, sql.ErrNoRows) {
			return ownerErr
		}
		hasOwner := ownerErr == nil

		if (hasWorker && workerStorageID != identity.StorageID.String()) || (hasOwner && ownerWorkerID != identity.WorkerID) {
			return conflictErr("identity_conflict", "Worker/storage identity is already bound")
		}

		if hasWorker && workerBootID != identity.BootID.String() {
			var exists int
			bootErr := conn.QueryRowContext(ctx, "SELECT 1 FROM worker_boots WHERE worker_id = ? AND boot_id = ?", identity.WorkerID, identity.BootID.String()).Scan(&exists)
			if bootErr == nil {
				return conflictErr("registration_required", "Retired worker boot cannot register again")
			}
			if !errors.Is(bootErr, sql.ErrNoRows) {
				return bootErr
			}
		}

		if _, err := conn.ExecContext(
			ctx,
			`INSERT INTO workers(worker_id,storage_id,boot_id) VALUES (?,?,?)
			 ON CONFLICT(worker_id) DO UPDATE SET boot_id=excluded.boot_id,
			 free_bytes=NULL, last_heartbeat_at=NULL, state='RECONCILING'`,
			identity.WorkerID, identity.StorageID.String(), identity.BootID.String(),
		); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "INSERT OR IGNORE INTO worker_boots VALUES (?,?)", identity.WorkerID, identity.BootID.String()); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	_, _ = s.LogEvent(
		"controller.metadata",
		"INFO",
		"WORKER_REGISTERED",
		fmt.Sprintf("Worker %s registered (boot_id=%s, epoch=%d)", identity.WorkerID, identity.BootID, s.epoch),
		LogEventOptions{
			WorkerID: identity.WorkerID,
			Details: map[string]any{
				"storage_id": identity.StorageID.String(),
				"boot_id":    identity.BootID.String(),
				"epoch":      s.epoch,
			},
		},
	)
	return nil
}

// Workers returns all persisted worker rows ordered by worker_id.
func (s *MetadataStore) Workers() ([]map[string]any, error) {
	return s.queryRowsLocked("SELECT * FROM workers ORDER BY worker_id")
}

// AcceptHeartbeat persists worker capacity/heartbeat and deduplicates integrity reports.
func (s *MetadataStore) AcceptHeartbeat(heartbeat common.WorkerHeartbeat) ([]uuid.UUID, error) {
	type newReportEntry struct {
		report common.IntegrityReport
		known  bool
	}
	acknowledged := make([]uuid.UUID, 0, len(heartbeat.IntegrityReports))
	var newReports []newReportEntry

	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		var workerStorageID, workerBootID string
		err := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id=?", heartbeat.WorkerID).Scan(&workerStorageID, &workerBootID)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (workerStorageID != heartbeat.StorageID.String() || workerBootID != heartbeat.BootID.String())) {
			return conflictErr("registration_required", "Register this worker boot first")
		}
		if err != nil {
			return err
		}

		for _, report := range heartbeat.IntegrityReports {
			payloadBytes, err := json.Marshal(report)
			if err != nil {
				return err
			}
			payload := string(payloadBytes)

			var prevWorkerID, prevStorageID, prevReport string
			prevErr := conn.QueryRowContext(
				ctx,
				"SELECT worker_id, storage_id, report FROM integrity_reports WHERE report_id=?",
				report.ReportID.String(),
			).Scan(&prevWorkerID, &prevStorageID, &prevReport)
			if prevErr != nil && !errors.Is(prevErr, sql.ErrNoRows) {
				return prevErr
			}
			hasPrevious := prevErr == nil
			if hasPrevious && (prevWorkerID != heartbeat.WorkerID || prevStorageID != heartbeat.StorageID.String() || prevReport != payload) {
				return conflictErr("report_conflict", "Report ID is bound to a different fault")
			}

			if _, err := conn.ExecContext(
				ctx,
				"INSERT OR IGNORE INTO integrity_reports VALUES (?,?,?,?,?,1)",
				report.ReportID.String(),
				heartbeat.WorkerID,
				heartbeat.StorageID.String(),
				report.ChunkID.String(),
				payload,
			); err != nil {
				return err
			}

			if !hasPrevious {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE integrity_reports SET pending=0
					 WHERE worker_id=? AND chunk_id=? AND report_id<>?`,
					heartbeat.WorkerID, report.ChunkID.String(), report.ReportID.String(),
				); err != nil {
					return err
				}
			}

			var knownDummy int
			knownErr := conn.QueryRowContext(
				ctx,
				`SELECT 1 FROM chunks JOIN objects USING(object_id)
				 WHERE chunk_id=? AND object_id=? AND generation=? AND objects.state IN ('UPLOADING','ACTIVE')`,
				report.ChunkID.String(), report.ObjectID.String(), report.Generation.String(),
			).Scan(&knownDummy)
			if knownErr != nil && !errors.Is(knownErr, sql.ErrNoRows) {
				return knownErr
			}
			known := knownErr == nil

			if known && !hasPrevious {
				if _, err := conn.ExecContext(
					ctx,
					"INSERT OR REPLACE INTO placement_faults VALUES (?,?,?)",
					report.ChunkID.String(), heartbeat.WorkerID, report.Outcome,
				); err != nil {
					return err
				}
			}
			if !hasPrevious {
				newReports = append(newReports, newReportEntry{report: report, known: known})
			}
			acknowledged = append(acknowledged, report.ReportID)
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE workers SET free_bytes=?, last_heartbeat_at=?,
			 state='RECONCILING' WHERE worker_id=?`,
			heartbeat.FreeBytes, common.SQLiteNow(), heartbeat.WorkerID,
		); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Only emit logs after COMMIT has succeeded.
	for _, item := range newReports {
		suffix := " [not active]"
		if item.known {
			suffix = " [queued for repair]"
		}
		_, _ = s.LogEvent(
			"controller.metadata",
			"WARNING",
			"INTEGRITY_REPORT_RECEIVED",
			fmt.Sprintf(
				"Integrity fault reported by %s: chunk %s (object %s) outcome=%s%s",
				heartbeat.WorkerID, item.report.ChunkID, item.report.ObjectID, item.report.Outcome, suffix,
			),
			LogEventOptions{
				ObjectID: item.report.ObjectID.String(),
				ChunkID:  item.report.ChunkID.String(),
				WorkerID: heartbeat.WorkerID,
				Details: map[string]any{
					"report_id":    item.report.ReportID.String(),
					"outcome":      item.report.Outcome,
					"known_active": item.known,
				},
			},
		)
	}
	return acknowledged, nil
}

func nextSequenceLocked(conn *sql.Conn) (int64, error) {
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, "UPDATE counters SET sequence = sequence + 1 WHERE singleton = 1"); err != nil {
		return 0, err
	}
	var seq int64
	err := conn.QueryRowContext(ctx, "SELECT sequence FROM counters").Scan(&seq)
	return seq, err
}

func (s *MetadataStore) newOperationLocked(conn *sql.Conn, obj objectRecord, kind string, extra map[string]any) (map[string]any, error) {
	seq, err := nextSequenceLocked(conn)
	if err != nil {
		return nil, err
	}
	op := map[string]any{
		"operation_id":       uuid.NewString(),
		"operation_sequence": seq,
		"controller_epoch":   s.epoch,
		"object_id":          obj.ObjectID,
		"generation":         obj.Generation,
		"chunk_id":           nil,
		"worker_id":          nil,
		"storage_id":         nil,
		"boot_id":            nil,
		"length_bytes":       nil,
		"sha256":             nil,
		"kind":               kind,
		"state":              "PENDING",
	}
	for k, v := range extra {
		op[k] = v
	}

	cols := []string{
		"operation_id", "operation_sequence", "controller_epoch",
		"object_id", "generation", "chunk_id", "worker_id",
		"storage_id", "boot_id", "length_bytes", "sha256", "kind",
	}
	args := make([]any, len(cols))
	for i, c := range cols {
		args[i] = op[c]
	}
	query := fmt.Sprintf("INSERT INTO operations (%s) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", strings.Join(cols, ","))
	if _, err := conn.ExecContext(context.Background(), query, args...); err != nil {
		return nil, err
	}
	return op, nil
}

func scanSingleRow(rows *sql.Rows) (map[string]any, error) {
	res, err := common.ScanRows(rows)
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, nil
	}
	return res[0], nil
}

// CreatePutIntent allocates and persists a durable PUT operation intent.
func (s *MetadataStore) CreatePutIntent(objectID, chunkID uuid.UUID, workerID string, repair, renew bool) (map[string]any, error) {
	var result map[string]any
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		if obj.State != "UPLOADING" && obj.State != "ACTIVE" {
			return conflictErr("object_not_writable", "Object is no longer writable")
		}

		var chunkSizeBytes int64
		var chunkSHA256 string
		chunkErr := conn.QueryRowContext(ctx, "SELECT size_bytes, sha256 FROM chunks WHERE chunk_id = ? AND object_id = ?", chunkID.String(), objectID.String()).Scan(&chunkSizeBytes, &chunkSHA256)
		var workerStorageID, workerBootID string
		workerErr := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id = ?", workerID).Scan(&workerStorageID, &workerBootID)

		if errors.Is(chunkErr, sql.ErrNoRows) || errors.Is(workerErr, sql.ErrNoRows) {
			return conflictErr("identity_conflict", "Unknown chunk or worker")
		}
		if chunkErr != nil {
			return chunkErr
		}
		if workerErr != nil {
			return workerErr
		}

		var oldOp map[string]any
		if repair {
			if obj.State != "ACTIVE" {
				return conflictErr("stale_operation", "Repair requires an active object")
			}
			rows, err := conn.QueryContext(
				ctx,
				`SELECT operations.* FROM repair_writes
				 JOIN operations USING(operation_id) WHERE repair_writes.chunk_id=?
				 AND repair_writes.worker_id=?`,
				chunkID.String(), workerID,
			)
			if err != nil {
				return err
			}
			oldOp, err = scanSingleRow(rows)
			if err != nil {
				return err
			}
			if oldOp != nil && !renew &&
				oldOp["controller_epoch"] == s.epoch &&
				oldOp["storage_id"] == workerStorageID &&
				oldOp["boot_id"] == workerBootID {
				result = oldOp
				return nil
			}
		}

		op, err := s.newOperationLocked(conn, obj, "PUT", map[string]any{
			"chunk_id":     chunkID.String(),
			"worker_id":    workerID,
			"storage_id":   workerStorageID,
			"boot_id":      workerBootID,
			"length_bytes": chunkSizeBytes,
			"sha256":       chunkSHA256,
		})
		if err != nil {
			return err
		}
		if repair {
			if oldOp != nil {
				if _, err := conn.ExecContext(ctx, "UPDATE operations SET state='DONE' WHERE operation_id=?", oldOp["operation_id"]); err != nil {
					return err
				}
			}
			if _, err := conn.ExecContext(ctx, "INSERT OR REPLACE INTO repair_writes VALUES (?,?,?)", chunkID.String(), workerID, op["operation_id"]); err != nil {
				return err
			}
		}
		result = op
		return nil
	})
	return result, err
}

// RecordReceipt validates a worker's ChunkReceipt against the durable PUT intent and records the replica.
func (s *MetadataStore) RecordReceipt(receipt common.ChunkReceipt) error {
	receiptBytes, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	receiptJSON := string(receiptBytes)

	return s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		rows, err := conn.QueryContext(ctx, "SELECT * FROM operations WHERE operation_id = ?", receipt.OperationID.String())
		if err != nil {
			return err
		}
		op, err := scanSingleRow(rows)
		if err != nil {
			return err
		}
		if op == nil || op["kind"] != "PUT" ||
			op["object_id"] != receipt.ObjectID.String() ||
			op["generation"] != receipt.Generation.String() ||
			op["operation_id"] != receipt.OperationID.String() ||
			op["controller_epoch"] != receipt.ControllerEpoch ||
			op["operation_sequence"] != receipt.OperationSeq ||
			op["worker_id"] != receipt.WorkerID ||
			op["storage_id"] != receipt.StorageID.String() ||
			op["boot_id"] != receipt.BootID.String() ||
			op["chunk_id"] != receipt.ChunkID.String() ||
			op["length_bytes"] != receipt.LengthBytes ||
			op["sha256"] != receipt.SHA256 {
			return conflictErr("receipt_mismatch", "Receipt does not match the durable PUT intent")
		}

		obj, err := getObjectLocked(conn, receipt.ObjectID)
		if err != nil {
			return err
		}
		var workerStorageID, workerBootID string
		workerErr := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id = ?", receipt.WorkerID).Scan(&workerStorageID, &workerBootID)
		if workerErr != nil && !errors.Is(workerErr, sql.ErrNoRows) {
			return workerErr
		}
		if (obj.State != "UPLOADING" && obj.State != "ACTIVE") ||
			op["controller_epoch"] != s.epoch ||
			workerErr != nil ||
			workerStorageID != receipt.StorageID.String() ||
			workerBootID != receipt.BootID.String() {
			return conflictErr("stale_operation", "Object, controller, or worker has changed")
		}

		var currentSeq int64
		curErr := conn.QueryRowContext(
			ctx,
			`SELECT operations.operation_sequence FROM replicas
			 JOIN operations USING(operation_id) WHERE replicas.chunk_id=? AND replicas.worker_id=?`,
			receipt.ChunkID.String(), receipt.WorkerID,
		).Scan(&currentSeq)
		if curErr != nil && !errors.Is(curErr, sql.ErrNoRows) {
			return curErr
		}
		hasCurrent := curErr == nil
		if hasCurrent && currentSeq > receipt.OperationSeq {
			return conflictErr("stale_operation", "A newer placement already exists")
		}
		if op["state"] == "DONE" && (!hasCurrent || currentSeq != receipt.OperationSeq) {
			return conflictErr("stale_operation", "The PUT intent has been superseded")
		}

		if _, err := conn.ExecContext(
			ctx,
			"INSERT OR REPLACE INTO replicas VALUES (?,?,?,?)",
			receipt.ChunkID.String(), receipt.WorkerID, receipt.OperationID.String(), receiptJSON,
		); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "UPDATE operations SET state = 'DONE' WHERE operation_id = ?", receipt.OperationID.String()); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM placement_faults WHERE chunk_id=? AND worker_id=?", receipt.ChunkID.String(), receipt.WorkerID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM repair_writes WHERE operation_id=?", receipt.OperationID.String()); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM replica_retirements WHERE chunk_id=? AND worker_id=?", receipt.ChunkID.String(), receipt.WorkerID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "UPDATE integrity_reports SET pending=0 WHERE chunk_id=? AND worker_id=?", receipt.ChunkID.String(), receipt.WorkerID); err != nil {
			return err
		}
		return nil
	})
}

// PublishUpload transitions a fully replicated UPLOADING object to ACTIVE.
func (s *MetadataStore) PublishUpload(objectID uuid.UUID) error {
	var manifest common.ObjectMetadata
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		if obj.State != "UPLOADING" {
			return conflictErr("object_not_writable", "Object is not an incomplete upload")
		}
		var deficientID string
		defErr := conn.QueryRowContext(
			ctx,
			`SELECT chunks.chunk_id FROM chunks
			 LEFT JOIN replicas USING(chunk_id)
			 LEFT JOIN operations ON replicas.operation_id=operations.operation_id
			 LEFT JOIN workers ON replicas.worker_id=workers.worker_id
			 WHERE chunks.object_id=? GROUP BY chunks.chunk_id
			 HAVING COUNT(replicas.worker_id) != 2 OR SUM(CASE WHEN
			     operations.controller_epoch=? AND operations.boot_id=workers.boot_id
			     AND operations.storage_id=workers.storage_id THEN 1 ELSE 0 END) != 2`,
			objectID.String(), s.epoch,
		).Scan(&deficientID)
		if defErr == nil {
			return conflictErr("incomplete_upload", "Every chunk needs two durable distinct placements")
		}
		if !errors.Is(defErr, sql.ErrNoRows) {
			return defErr
		}
		if _, err := conn.ExecContext(ctx, "UPDATE objects SET state = 'ACTIVE' WHERE object_id = ?", objectID.String()); err != nil {
			return err
		}
		updated, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		manifest, err = manifestLocked(conn, updated)
		return err
	})
	if err != nil {
		return err
	}

	placements := make(map[string][]string, len(manifest.Chunks))
	for _, c := range manifest.Chunks {
		locs := make([]string, len(c.Locations))
		copy(locs, c.Locations)
		placements[c.ChunkID.String()] = locs
	}
	_, _ = s.LogEvent(
		"controller.metadata",
		"INFO",
		"UPLOAD_PUBLISHED",
		fmt.Sprintf("Object %s (%s, %d bytes, %d chunks) published ACTIVE", objectID, manifest.Name, manifest.SizeBytes, manifest.ChunkCount),
		LogEventOptions{
			ObjectID: objectID.String(),
			Details: map[string]any{
				"name":        manifest.Name,
				"size_bytes":  manifest.SizeBytes,
				"chunk_count": manifest.ChunkCount,
				"sha256":      manifest.Checksum.Value,
				"placements":  placements,
			},
		},
	)
	return nil
}

// BeginDeletion persists a terminal TOMBSTONE intent and cleanup tasks for all 4 workers.
func (s *MetadataStore) BeginDeletion(objectID uuid.UUID, workerIDs []string, public bool) (map[string]any, error) {
	seen := make(map[string]bool, len(workerIDs))
	for _, wid := range workerIDs {
		seen[wid] = true
	}
	if len(seen) != len(common.WorkerIDs) {
		return nil, errors.New("Terminal cleanup must cover all four configured workers")
	}
	for _, wid := range common.WorkerIDs {
		if !seen[wid] {
			return nil, errors.New("Terminal cleanup must cover all four configured workers")
		}
	}

	var op map[string]any
	createdNew := false
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		if public && obj.State != "ACTIVE" && obj.State != "DELETING" {
			return common.NewAPIError(404, "object_not_found", "Object not found")
		}
		rows, err := conn.QueryContext(
			ctx,
			`SELECT operations.* FROM tombstones JOIN operations
			 USING(operation_id) WHERE tombstones.object_id=?`,
			objectID.String(),
		)
		if err != nil {
			return err
		}
		existing, err := scanSingleRow(rows)
		if err != nil {
			return err
		}
		if existing != nil {
			op = existing
			return nil
		}

		op, err = s.newOperationLocked(conn, obj, "TOMBSTONE", nil)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO tombstones VALUES (?,?,?,?)", objectID.String(), obj.Generation, op["operation_id"], common.SQLiteNow()); err != nil {
			return err
		}
		for _, wid := range workerIDs {
			if _, err := conn.ExecContext(ctx, "INSERT INTO cleanup(object_id, worker_id) VALUES (?,?)", objectID.String(), wid); err != nil {
				return err
			}
		}
		if _, err := conn.ExecContext(ctx, "UPDATE objects SET state='DELETING' WHERE object_id=?", objectID.String()); err != nil {
			return err
		}
		for _, table := range []string{"repair_writes", "replica_retirements", "placement_faults"} {
			if _, err := conn.ExecContext(
				ctx,
				fmt.Sprintf("DELETE FROM %s WHERE chunk_id IN (SELECT chunk_id FROM chunks WHERE object_id=?)", table),
				objectID.String(),
			); err != nil {
				return err
			}
		}
		if _, err := conn.ExecContext(
			ctx,
			"UPDATE integrity_reports SET pending=0 WHERE chunk_id IN (SELECT chunk_id FROM chunks WHERE object_id=?)",
			objectID.String(),
		); err != nil {
			return err
		}
		createdNew = true
		return nil
	})
	if err != nil {
		return nil, err
	}

	if createdNew {
		_, _ = s.LogEvent(
			"controller.metadata",
			"INFO",
			"DELETE_STARTED",
			fmt.Sprintf("Deletion started for object %s (public=%s, op_seq=%d)", objectID, common.PyBool(public), op["operation_sequence"]),
			LogEventOptions{
				ObjectID: objectID.String(),
				Details: map[string]any{
					"public":             public,
					"operation_id":       op["operation_id"],
					"operation_sequence": op["operation_sequence"],
				},
			},
		)
	}
	return op, nil
}

func (s *MetadataStore) queryRowsLocked(query string, args ...any) ([]map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("database is closed")
	}
	rows, err := s.conn.QueryContext(context.Background(), query, args...)
	if err != nil {
		return nil, err
	}
	res, err := common.ScanRows(rows)
	if err != nil {
		return nil, err
	}
	if res == nil {
		res = []map[string]any{}
	}
	return res, nil
}

// PendingOperations returns all PENDING operations ordered by sequence.
func (s *MetadataStore) PendingOperations() ([]map[string]any, error) {
	return s.queryRowsLocked("SELECT * FROM operations WHERE state='PENDING' ORDER BY operation_sequence")
}

// PendingCleanup returns all unacknowledged cleanup tasks ordered by object_id, worker_id.
func (s *MetadataStore) PendingCleanup() ([]map[string]any, error) {
	return s.queryRowsLocked("SELECT * FROM cleanup WHERE acknowledged=0 ORDER BY object_id, worker_id")
}

// PendingReports returns all pending integrity reports ordered by report_id.
func (s *MetadataStore) PendingReports() ([]map[string]any, error) {
	return s.queryRowsLocked("SELECT * FROM integrity_reports WHERE pending=1 ORDER BY report_id")
}

// AbortInterruptedUploads moves any UPLOADING objects left by a previous process into DELETING.
func (s *MetadataStore) AbortInterruptedUploads(workerIDs []string) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("database is closed")
	}
	rows, err := s.conn.QueryContext(context.Background(), "SELECT object_id FROM objects WHERE state='UPLOADING'")
	if err != nil {
		s.mu.Unlock()
		return err
	}
	var ids []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err != nil {
			rows.Close()
			s.mu.Unlock()
			return err
		}
		ids = append(ids, oid)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		s.mu.Unlock()
		return err
	}
	rows.Close()
	s.mu.Unlock()

	for _, idStr := range ids {
		oid, err := uuid.Parse(idStr)
		if err != nil {
			return err
		}
		if _, err := s.BeginDeletion(oid, workerIDs, false); err != nil {
			return err
		}
	}
	return nil
}

// CleanupIntent returns the active TOMBSTONE operation for objectID, re-fencing old epochs once.
func (s *MetadataStore) CleanupIntent(objectID uuid.UUID) (map[string]any, error) {
	var result map[string]any
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		obj, err := getObjectLocked(conn, objectID)
		if err != nil {
			return err
		}
		rows, err := conn.QueryContext(
			ctx,
			`SELECT operations.* FROM tombstones JOIN operations
			 USING(operation_id) WHERE tombstones.object_id=?`,
			objectID.String(),
		)
		if err != nil {
			return err
		}
		op, err := scanSingleRow(rows)
		if err != nil {
			return err
		}
		if op == nil {
			return conflictErr("identity_conflict", "No terminal cleanup intent")
		}
		if op["controller_epoch"] != s.epoch {
			if _, err := conn.ExecContext(ctx, "UPDATE operations SET state='DONE' WHERE operation_id=?", op["operation_id"]); err != nil {
				return err
			}
			op, err = s.newOperationLocked(conn, obj, "TOMBSTONE", nil)
			if err != nil {
				return err
			}
			if _, err := conn.ExecContext(ctx, "UPDATE tombstones SET operation_id=? WHERE object_id=?", op["operation_id"], objectID.String()); err != nil {
				return err
			}
		}
		result = op
		return nil
	})
	return result, err
}

// AcknowledgeCleanup records a worker's TombstoneReceipt and marks the object DELETED when all 4 confirm.
func (s *MetadataStore) AcknowledgeCleanup(receipt common.TombstoneReceipt) error {
	completed := false
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		rows, err := conn.QueryContext(
			ctx,
			`SELECT operations.* FROM tombstones JOIN operations
			 USING(operation_id) WHERE tombstones.object_id=?`,
			receipt.ObjectID.String(),
		)
		if err != nil {
			return err
		}
		op, err := scanSingleRow(rows)
		if err != nil {
			return err
		}

		var workerStorageID, workerBootID string
		workerErr := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id=?", receipt.WorkerID).Scan(&workerStorageID, &workerBootID)
		if workerErr != nil && !errors.Is(workerErr, sql.ErrNoRows) {
			return workerErr
		}
		hasWorker := workerErr == nil

		if op == nil || !hasWorker ||
			op["object_id"] != receipt.ObjectID.String() ||
			op["generation"] != receipt.Generation.String() ||
			op["operation_id"] != receipt.OperationID.String() ||
			op["controller_epoch"] != receipt.ControllerEpoch ||
			op["operation_sequence"] != receipt.OperationSeq ||
			workerStorageID != receipt.StorageID.String() ||
			workerBootID != receipt.BootID.String() ||
			op["controller_epoch"] != s.epoch {
			return conflictErr("receipt_mismatch", "Cleanup receipt does not match current intent/boot")
		}

		if _, err := conn.ExecContext(ctx, "UPDATE cleanup SET acknowledged=1 WHERE object_id=? AND worker_id=?", receipt.ObjectID.String(), receipt.WorkerID); err != nil {
			return err
		}
		var unacked int
		unackedErr := conn.QueryRowContext(ctx, "SELECT 1 FROM cleanup WHERE object_id=? AND acknowledged=0", receipt.ObjectID.String()).Scan(&unacked)
		if unackedErr != nil && !errors.Is(unackedErr, sql.ErrNoRows) {
			return unackedErr
		}
		completed = errors.Is(unackedErr, sql.ErrNoRows)
		if completed {
			if _, err := conn.ExecContext(ctx, "UPDATE objects SET state='DELETED' WHERE object_id=?", receipt.ObjectID.String()); err != nil {
				return err
			}
			if _, err := conn.ExecContext(ctx, "UPDATE operations SET state='DONE' WHERE object_id=?", receipt.ObjectID.String()); err != nil {
				return err
			}
			if _, err := conn.ExecContext(
				ctx,
				`DELETE FROM replicas WHERE chunk_id IN
				 (SELECT chunk_id FROM chunks WHERE object_id=?)`,
				receipt.ObjectID.String(),
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	_, _ = s.LogEvent(
		"controller.metadata",
		"INFO",
		"WORKER_CLEANUP_ACKNOWLEDGED",
		fmt.Sprintf("Worker %s acknowledged cleanup for object %s", receipt.WorkerID, receipt.ObjectID),
		LogEventOptions{
			ObjectID: receipt.ObjectID.String(),
			WorkerID: receipt.WorkerID,
			Details: map[string]any{
				"operation_id":       receipt.OperationID.String(),
				"operation_sequence": receipt.OperationSeq,
			},
		},
	)
	if completed {
		_, _ = s.LogEvent(
			"controller.metadata",
			"INFO",
			"DELETE_COMPLETED",
			fmt.Sprintf("Object %s fully deleted across all workers", receipt.ObjectID),
			LogEventOptions{ObjectID: receipt.ObjectID.String()},
		)
	}
	return nil
}

// WorkerPlacements returns the chunk placements currently recorded for workerID.
func (s *MetadataStore) WorkerPlacements(workerID string) ([]map[string]any, error) {
	return s.queryRowsLocked(
		`SELECT chunks.*, objects.generation, objects.state, operations.operation_sequence FROM replicas
		 JOIN chunks USING(chunk_id) JOIN objects USING(object_id)
		 JOIN operations ON operations.operation_id=replicas.operation_id
		 WHERE replicas.worker_id=?`,
		workerID,
	)
}

// InventoryAuthority returns the authoritative chunk/operation row for a reported worker inventory entry.
func (s *MetadataStore) InventoryAuthority(chunkID uuid.UUID, workerID string, sequence *int64) (map[string]any, error) {
	var seqParam any
	if sequence != nil {
		seqParam = *sequence
	}
	rows, err := s.queryRowsLocked(
		`SELECT chunks.*, objects.generation, objects.state,
		 operations.operation_sequence, operations.operation_id,
		 EXISTS (SELECT 1 FROM repair_writes WHERE repair_writes.chunk_id=chunks.chunk_id
		     AND repair_writes.worker_id=operations.worker_id)
		     AS pending_repair
		 FROM chunks JOIN objects USING(object_id)
		 JOIN operations USING(chunk_id) WHERE chunks.chunk_id=?
		 AND operations.worker_id=? AND operations.kind='PUT'
		 AND (? IS NULL OR operations.operation_sequence=?)
		 ORDER BY operations.operation_sequence DESC LIMIT 1`,
		chunkID.String(), workerID, seqParam, seqParam,
	)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

// ActiveChunkPlacements returns chunk/replica/fault/retirement rows for all ACTIVE objects.
func (s *MetadataStore) ActiveChunkPlacements() ([]map[string]any, error) {
	return s.queryRowsLocked(
		`SELECT
		 chunks.*, objects.generation, replicas.worker_id, operations.operation_sequence,
		 placement_faults.reason, replica_retirements.operation_id AS retirement_id
		 FROM chunks JOIN objects USING(object_id)
		 LEFT JOIN replicas USING(chunk_id)
		 LEFT JOIN operations ON replicas.operation_id=operations.operation_id
		 LEFT JOIN placement_faults ON placement_faults.chunk_id=chunks.chunk_id
		     AND placement_faults.worker_id=replicas.worker_id
		 LEFT JOIN replica_retirements ON replica_retirements.chunk_id=chunks.chunk_id
		     AND replica_retirements.worker_id=replicas.worker_id
		 WHERE objects.state='ACTIVE' ORDER BY chunks.chunk_id, replicas.worker_id`,
	)
}

// BeginRetirement persists or reuses a retirement intent for an excess replica.
func (s *MetadataStore) BeginRetirement(chunk map[string]any, workerID string) (map[string]any, error) {
	oidStr, _ := chunk["object_id"].(string)
	oid, err := uuid.Parse(oidStr)
	if err != nil {
		return nil, err
	}
	cidStr, _ := chunk["chunk_id"].(string)

	var result map[string]any
	err = s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		obj, err := getObjectLocked(conn, oid)
		if err != nil {
			return err
		}
		var placementID string
		plErr := conn.QueryRowContext(ctx, "SELECT operation_id FROM replicas WHERE chunk_id=? AND worker_id=?", cidStr, workerID).Scan(&placementID)
		var workerStorageID, workerBootID string
		wErr := conn.QueryRowContext(ctx, "SELECT storage_id, boot_id FROM workers WHERE worker_id=?", workerID).Scan(&workerStorageID, &workerBootID)

		if (plErr != nil && !errors.Is(plErr, sql.ErrNoRows)) || (wErr != nil && !errors.Is(wErr, sql.ErrNoRows)) {
			if plErr != nil && !errors.Is(plErr, sql.ErrNoRows) {
				return plErr
			}
			return wErr
		}
		if obj.State != "ACTIVE" || errors.Is(plErr, sql.ErrNoRows) || errors.Is(wErr, sql.ErrNoRows) {
			return conflictErr("stale_operation", "Placement is no longer eligible for retirement")
		}

		rows, err := conn.QueryContext(ctx, "SELECT * FROM replica_retirements WHERE chunk_id=? AND worker_id=?", cidStr, workerID)
		if err != nil {
			return err
		}
		old, err := scanSingleRow(rows)
		if err != nil {
			return err
		}

		var op map[string]any
		if old != nil &&
			old["placement_id"] == placementID &&
			old["controller_epoch"] == s.epoch &&
			old["storage_id"] == workerStorageID &&
			old["boot_id"] == workerBootID {
			op = old
		} else {
			seq, err := nextSequenceLocked(conn)
			if err != nil {
				return err
			}
			op = map[string]any{
				"chunk_id":           cidStr,
				"worker_id":          workerID,
				"placement_id":       placementID,
				"operation_id":       uuid.NewString(),
				"operation_sequence": seq,
				"controller_epoch":   s.epoch,
				"storage_id":         workerStorageID,
				"boot_id":            workerBootID,
			}
			if _, err := conn.ExecContext(
				ctx,
				"INSERT OR REPLACE INTO replica_retirements VALUES (?,?,?,?,?,?,?,?)",
				op["chunk_id"], op["worker_id"], op["placement_id"], op["operation_id"],
				op["operation_sequence"], op["controller_epoch"], op["storage_id"], op["boot_id"],
			); err != nil {
				return err
			}
		}
		op["object_id"] = obj.ObjectID
		op["generation"] = obj.Generation
		result = op
		return nil
	})
	return result, err
}

// FinishRetirement removes the retired replica record after worker confirmation.
func (s *MetadataStore) FinishRetirement(op map[string]any) error {
	cidStr, _ := op["chunk_id"].(string)
	workerID, _ := op["worker_id"].(string)
	oidStr, _ := op["object_id"].(string)
	oid, err := uuid.Parse(oidStr)
	if err != nil {
		return err
	}
	opID, _ := op["operation_id"].(string)
	placementID, _ := op["placement_id"].(string)

	return s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		rows, err := conn.QueryContext(ctx, "SELECT * FROM replica_retirements WHERE chunk_id=? AND worker_id=?", cidStr, workerID)
		if err != nil {
			return err
		}
		intent, err := scanSingleRow(rows)
		if err != nil {
			return err
		}
		obj, err := getObjectLocked(conn, oid)
		if err != nil {
			return err
		}
		if intent == nil || intent["operation_id"] != opID || obj.State != "ACTIVE" {
			return conflictErr("stale_operation", "Retirement was superseded")
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM replicas WHERE chunk_id=? AND worker_id=? AND operation_id=?", cidStr, workerID, placementID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE operations SET state='DONE' WHERE operation_id IN
			 (SELECT operation_id FROM repair_writes WHERE chunk_id=? AND worker_id=?)`,
			cidStr, workerID,
		); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM repair_writes WHERE chunk_id=? AND worker_id=?", cidStr, workerID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM replica_retirements WHERE chunk_id=? AND worker_id=?", cidStr, workerID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM placement_faults WHERE chunk_id=? AND worker_id=?", cidStr, workerID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "UPDATE integrity_reports SET pending=0 WHERE chunk_id=? AND worker_id=?", cidStr, workerID); err != nil {
			return err
		}
		return nil
	})
}

// PlacementFault records a placement fault and logs PLACEMENT_FAULT_RECORDED.
func (s *MetadataStore) PlacementFault(chunkID uuid.UUID, workerID, reason string) error {
	var objectID string
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		if _, err := conn.ExecContext(ctx, "INSERT OR REPLACE INTO placement_faults VALUES (?,?,?)", chunkID.String(), workerID, reason); err != nil {
			return err
		}
		err := conn.QueryRowContext(ctx, "SELECT object_id FROM chunks WHERE chunk_id = ?", chunkID.String()).Scan(&objectID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	_, _ = s.LogEvent(
		"controller.metadata",
		"WARNING",
		"PLACEMENT_FAULT_RECORDED",
		fmt.Sprintf("Marked chunk %s on %s as faulty (reason: %s)", chunkID, workerID, reason),
		LogEventOptions{
			ObjectID: objectID,
			ChunkID:  chunkID.String(),
			WorkerID: workerID,
			Details:  map[string]any{"reason": reason},
		},
	)
	return nil
}

// FaultyPlacements returns the set of all (chunk_id, worker_id) entries in placement_faults.
func (s *MetadataStore) FaultyPlacements() (map[PlacementKey]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("database is closed")
	}
	rows, err := s.conn.QueryContext(context.Background(), "SELECT chunk_id, worker_id FROM placement_faults")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[PlacementKey]bool{}
	for rows.Next() {
		var cid, wid string
		if err := rows.Scan(&cid, &wid); err != nil {
			return nil, err
		}
		out[PlacementKey{ChunkID: cid, WorkerID: wid}] = true
	}
	return out, rows.Err()
}

// ConfirmPlacements clears placement_faults and pending integrity_reports for verified chunks.
func (s *MetadataStore) ConfirmPlacements(workerID string, chunkIDs []string) error {
	return s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		for _, cid := range chunkIDs {
			if _, err := conn.ExecContext(ctx, "DELETE FROM placement_faults WHERE worker_id=? AND chunk_id=?", workerID, cid); err != nil {
				return err
			}
			if _, err := conn.ExecContext(ctx, "UPDATE integrity_reports SET pending=0 WHERE worker_id=? AND chunk_id=?", workerID, cid); err != nil {
				return err
			}
		}
		return nil
	})
}

// NextPlacementCursor returns the current rotation cursor and advances it modulo 4.
func (s *MetadataStore) NextPlacementCursor() (int, error) {
	var cursor int
	err := s.WithTx(func(conn *sql.Conn) error {
		ctx := context.Background()
		if err := conn.QueryRowContext(ctx, "SELECT cursor FROM placement_rotation").Scan(&cursor); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "UPDATE placement_rotation SET cursor=?", (cursor+1)%4); err != nil {
			return err
		}
		return nil
	})
	return cursor, err
}

func nullableStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// LogEvent persists a structured event into event_logs and emits a console line.
// It must never be called while holding MetadataStore.mu.
func (s *MetadataStore) LogEvent(component, level, eventType, message string, opts ...LogEventOptions) (int64, error) {
	var opt LogEventOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	ts := common.SQLiteNow()
	levelNorm := strings.ToUpper(level)
	detailsMap := opt.Details
	if detailsMap == nil {
		detailsMap = map[string]any{}
	}
	payload, err := encodeJSONNoEscape(detailsMap)
	if err != nil {
		return -1, err
	}

	var logID int64 = -1
	s.mu.Lock()
	if !s.closed {
		err = s.withTxLocked(func(conn *sql.Conn) error {
			res, err := conn.ExecContext(
				context.Background(),
				`INSERT INTO event_logs (
				    timestamp, level, component, event_type, message,
				    object_id, chunk_id, worker_id, source_worker_id,
				    destination_worker_id, details
				) VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
				ts,
				levelNorm,
				component,
				eventType,
				message,
				nullableStr(opt.ObjectID),
				nullableStr(opt.ChunkID),
				nullableStr(opt.WorkerID),
				nullableStr(opt.SourceWorkerID),
				nullableStr(opt.DestinationWorkerID),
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
	}
	s.mu.Unlock()

	if err != nil {
		return -1, err
	}
	common.EmitConsole(component, levelNorm, eventType, message)
	return logID, nil
}

// QueryLogs returns event_logs matching filter in chronological order.
func (s *MetadataStore) QueryLogs(f common.LogFilter) ([]map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("database is closed")
	}
	return common.QueryEventLogs(context.Background(), s.conn, f, common.ControllerEventLogCols)
}

// RecordRepair inserts a chunk_repairs row and returns the inserted record map.
func (s *MetadataStore) RecordRepair(chunkID, objectID string, sourceWorkerID *string, destinationWorkerID, operationID string, operationSequence int64, reason string) (map[string]any, error) {
	ts := common.SQLiteNow()
	var srcArg any
	var srcVal any
	if sourceWorkerID != nil && *sourceWorkerID != "" {
		srcArg = *sourceWorkerID
		srcVal = *sourceWorkerID
	}
	var repairID int64
	err := s.WithTx(func(conn *sql.Conn) error {
		res, err := conn.ExecContext(
			context.Background(),
			`INSERT INTO chunk_repairs (
			    chunk_id, object_id, source_worker_id, destination_worker_id,
			    operation_id, operation_sequence, reason, repaired_at
			) VALUES (?,?,?,?,?,?,?,?)`,
			chunkID, objectID, srcArg, destinationWorkerID, operationID, operationSequence, reason, ts,
		)
		if err != nil {
			return err
		}
		repairID, err = res.LastInsertId()
		return err
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"repair_id":             repairID,
		"chunk_id":              chunkID,
		"object_id":             objectID,
		"source_worker_id":      srcVal,
		"destination_worker_id": destinationWorkerID,
		"operation_id":          operationID,
		"operation_sequence":    operationSequence,
		"reason":                reason,
		"repaired_at":           ts,
	}, nil
}

// ListRepairs returns chunk_repairs rows matching filter in chronological order with formatted messages.
func (s *MetadataStore) ListRepairs(f common.RepairFilter) ([]map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("database is closed")
	}
	rows, err := common.QueryChunkRepairs(context.Background(), s.conn, f)
	if err != nil {
		return nil, err
	}
	for _, item := range rows {
		src := "local-recovery"
		if sVal, ok := item["source_worker_id"].(string); ok && sVal != "" {
			src = sVal
		}
		item["message"] = fmt.Sprintf(
			"Chunk %v (object %v) on %v was repaired from %s (reason: %v, op_seq: %v)",
			item["chunk_id"], item["object_id"], item["destination_worker_id"],
			src, item["reason"], item["operation_sequence"],
		)
	}
	return rows, nil
}

// PlacementRepairMap maps (chunk_id, worker_id) to its repair record when the active replica came from a repair.
func (s *MetadataStore) PlacementRepairMap(chunkIDs []string) (map[PlacementKey]map[string]any, error) {
	out := map[PlacementKey]map[string]any{}
	if len(chunkIDs) == 0 {
		return out, nil
	}
	placeholders := strings.TrimRight(strings.Repeat("?,", len(chunkIDs)), ",")
	args := make([]any, len(chunkIDs))
	for i, id := range chunkIDs {
		args[i] = id
	}
	rows, err := s.queryRowsLocked(
		fmt.Sprintf(
			`SELECT cr.* FROM replicas r
			 JOIN chunk_repairs cr
			   ON cr.chunk_id = r.chunk_id
			  AND cr.destination_worker_id = r.worker_id
			  AND cr.operation_id = r.operation_id
			 WHERE r.chunk_id IN (%s)
			 ORDER BY cr.repair_id ASC`,
			placeholders,
		),
		args...,
	)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		cid, _ := row["chunk_id"].(string)
		wid, _ := row["destination_worker_id"].(string)
		out[PlacementKey{ChunkID: cid, WorkerID: wid}] = row
	}
	return out, nil
}

// WorkerFaultCount returns the number of active placement faults on workerID.
func (s *MetadataStore) WorkerFaultCount(workerID string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, errors.New("database is closed")
	}
	var count int64
	err := s.conn.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM placement_faults WHERE worker_id = ?", workerID).Scan(&count)
	return count, err
}

// FaultReason returns the recorded fault reason for (chunkID, workerID) if present.
func (s *MetadataStore) FaultReason(chunkID uuid.UUID, workerID string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", false, errors.New("database is closed")
	}
	var reason string
	err := s.conn.QueryRowContext(context.Background(), "SELECT reason FROM placement_faults WHERE chunk_id = ? AND worker_id = ?", chunkID.String(), workerID).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return reason, true, nil
}
