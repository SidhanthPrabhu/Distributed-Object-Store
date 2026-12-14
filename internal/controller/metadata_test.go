package controller_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

func newTestStore(t *testing.T) *controller.MetadataStore {
	t.Helper()
	store, err := controller.NewMetadataStore(filepath.Join(t.TempDir(), "controller.sqlite3"))
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store
}

func makeIdentities() []common.WorkerRegistration {
	out := make([]common.WorkerRegistration, 4)
	for i := 0; i < 4; i++ {
		out[i] = common.WorkerRegistration{
			WorkerID:  common.WorkerIDs[i],
			StorageID: uuid.New(),
			BootID:    uuid.New(),
		}
	}
	return out
}

func makeManifest(data []byte, chunkSize int64) common.ObjectMetadata {
	now := common.Now()
	var chunks []common.ChunkMetadata
	for i := 0; i < len(data); i += int(chunkSize) {
		end := i + int(chunkSize)
		if end > len(data) {
			end = len(data)
		}
		part := data[i:end]
		chunks = append(chunks, common.ChunkMetadata{
			ChunkID:   uuid.New(),
			Ordinal:   int64(len(chunks)),
			SizeBytes: int64(len(part)),
			SHA256:    common.HexSHA256(part),
			Locations: []string{},
		})
	}
	if chunks == nil {
		chunks = []common.ChunkMetadata{}
	}
	h := sha256.Sum256(data)
	return common.ObjectMetadata{
		ObjectID:         uuid.New(),
		Generation:       uuid.New(),
		Name:             "example.bin",
		SizeBytes:        int64(len(data)),
		ContentType:      "application/octet-stream",
		CreatedAt:        now,
		ModifiedAt:       now,
		Checksum:         common.Checksum{Algorithm: "sha256", Value: hex.EncodeToString(h[:])},
		ChunkSizeBytes:   chunkSize,
		ChunkCount:       int64(len(chunks)),
		MetadataRevision: 1,
		CustomMetadata:   map[string]any{"course": map[string]any{"part": float64(1)}},
		Chunks:           chunks,
	}
}

func makeReceipt(intent map[string]any, mutate func(*common.ChunkReceipt)) common.ChunkReceipt {
	r := common.ChunkReceipt{
		ObjectID:        uuid.MustParse(intent["object_id"].(string)),
		Generation:      uuid.MustParse(intent["generation"].(string)),
		OperationID:     uuid.MustParse(intent["operation_id"].(string)),
		ControllerEpoch: intent["controller_epoch"].(int64),
		OperationSeq:    intent["operation_sequence"].(int64),
		WorkerID:        intent["worker_id"].(string),
		StorageID:       uuid.MustParse(intent["storage_id"].(string)),
		BootID:          uuid.MustParse(intent["boot_id"].(string)),
		ChunkID:         uuid.MustParse(intent["chunk_id"].(string)),
		LengthBytes:     intent["length_bytes"].(int64),
		SHA256:          intent["sha256"].(string),
		Durable:         true,
	}
	if mutate != nil {
		mutate(&r)
	}
	return r
}

func setupUpload(t *testing.T, store *controller.MetadataStore, identities []common.WorkerRegistration) common.ObjectMetadata {
	t.Helper()
	for _, id := range identities {
		if err := store.Register(id); err != nil {
			t.Fatalf("Register(%s): %v", id.WorkerID, err)
		}
	}
	m := makeManifest([]byte("abcdef"), 4)
	if err := store.CreateUpload(m); err != nil {
		t.Fatalf("CreateUpload: %v", err)
	}
	return m
}

func assertAPIError(t *testing.T, err error, wantStatus int, wantCode string) *common.APIError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected APIError(%d, %s), got nil", wantStatus, wantCode)
	}
	apiErr, ok := common.AsAPIError(err)
	if !ok {
		t.Fatalf("expected *common.APIError, got %T: %v", err, err)
	}
	if wantStatus != 0 && apiErr.StatusCode != wantStatus {
		t.Fatalf("status=%d, want %d (code=%s msg=%s)", apiErr.StatusCode, wantStatus, apiErr.Code, apiErr.Message)
	}
	if wantCode != "" && apiErr.Code != wantCode {
		t.Fatalf("code=%q, want %q (msg=%s)", apiErr.Code, wantCode, apiErr.Message)
	}
	return apiErr
}

func TestUploadHiddenUntilTwoDurableDistinctCopies(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	manifest := setupUpload(t, store, identities)

	_, err := store.GetManifest(manifest.ObjectID, false)
	assertAPIError(t, err, 404, "")

	for _, chunk := range manifest.Chunks {
		op, err := store.CreatePutIntent(manifest.ObjectID, chunk.ChunkID, "worker1", false, false)
		if err != nil {
			t.Fatalf("CreatePutIntent worker1: %v", err)
		}
		if err := store.RecordReceipt(makeReceipt(op, nil)); err != nil {
			t.Fatalf("RecordReceipt 1: %v", err)
		}
		// A retry is not a second copy.
		if err := store.RecordReceipt(makeReceipt(op, nil)); err != nil {
			t.Fatalf("RecordReceipt 2: %v", err)
		}
	}

	err = store.PublishUpload(manifest.ObjectID)
	assertAPIError(t, err, 409, "incomplete_upload")

	for _, chunk := range manifest.Chunks {
		op, err := store.CreatePutIntent(manifest.ObjectID, chunk.ChunkID, "worker2", false, false)
		if err != nil {
			t.Fatalf("CreatePutIntent worker2: %v", err)
		}
		if err := store.RecordReceipt(makeReceipt(op, nil)); err != nil {
			t.Fatalf("RecordReceipt worker2: %v", err)
		}
	}

	if err := store.PublishUpload(manifest.ObjectID); err != nil {
		t.Fatalf("PublishUpload: %v", err)
	}
	result, err := store.GetManifest(manifest.ObjectID, false)
	if err != nil {
		t.Fatalf("GetManifest: %v", err)
	}
	for _, c := range result.Chunks {
		if !reflect.DeepEqual(c.Locations, []string{"worker1", "worker2"}) {
			t.Fatalf("chunk locations=%v, want [worker1 worker2]", c.Locations)
		}
	}
	if result.Checksum != manifest.Checksum {
		t.Fatalf("checksum mismatch: got %v, want %v", result.Checksum, manifest.Checksum)
	}
}

func TestEmptyUploadHasNoFakeChunks(t *testing.T) {
	store := newTestStore(t)
	manifest := makeManifest([]byte{}, 4)
	if err := store.CreateUpload(manifest); err != nil {
		t.Fatalf("CreateUpload: %v", err)
	}
	if err := store.PublishUpload(manifest.ObjectID); err != nil {
		t.Fatalf("PublishUpload: %v", err)
	}
	got, err := store.GetManifest(manifest.ObjectID, false)
	if err != nil {
		t.Fatalf("GetManifest: %v", err)
	}
	if got.ObjectID != manifest.ObjectID || len(got.Chunks) != 0 || got.Checksum != manifest.Checksum {
		t.Fatalf("unexpected manifest: %+v", got)
	}
}

func TestReceiptMustMatchDurableIntent(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*common.ChunkReceipt)
	}{
		{"sha256", func(r *common.ChunkReceipt) {
			r.SHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		}},
		{"length_bytes", func(r *common.ChunkReceipt) { r.LengthBytes = 100 }},
		{"operation_sequence", func(r *common.ChunkReceipt) { r.OperationSeq = 999 }},
		{"generation", func(r *common.ChunkReceipt) { r.Generation = uuid.New() }},
		{"storage_id", func(r *common.ChunkReceipt) { r.StorageID = uuid.New() }},
		{"boot_id", func(r *common.ChunkReceipt) { r.BootID = uuid.New() }},
		{"worker_id", func(r *common.ChunkReceipt) { r.WorkerID = "worker2" }},
		{"controller_epoch", func(r *common.ChunkReceipt) { r.ControllerEpoch = 999 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestStore(t)
			identities := makeIdentities()
			manifest := setupUpload(t, store, identities)
			op, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
			if err != nil {
				t.Fatalf("CreatePutIntent: %v", err)
			}
			err = store.RecordReceipt(makeReceipt(op, tc.mutate))
			assertAPIError(t, err, 409, "receipt_mismatch")

			got, err := store.GetManifest(manifest.ObjectID, true)
			if err != nil {
				t.Fatalf("GetManifest: %v", err)
			}
			if got.ObjectID != manifest.ObjectID || len(got.Chunks) != len(manifest.Chunks) {
				t.Fatalf("manifest mismatch")
			}
			pending, err := store.PendingOperations()
			if err != nil || len(pending) != 1 {
				t.Fatalf("pending=%d err=%v, want 1", len(pending), err)
			}
		})
	}
}

func TestRestartRetainsManifestIntentsTombstonesAndSequences(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.sqlite3")
	identities := makeIdentities()

	first, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore first: %v", err)
	}
	manifest := setupUpload(t, first, identities)
	pending, err := first.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent: %v", err)
	}
	oldEpoch := first.Epoch()
	deletion, err := first.BeginDeletion(manifest.ObjectID, common.WorkerIDs[:], false)
	if err != nil {
		t.Fatalf("BeginDeletion: %v", err)
	}
	_ = first.Close()

	second, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore second: %v", err)
	}
	defer second.Close()

	if second.Epoch() != oldEpoch+1 {
		t.Fatalf("epoch=%d, want %d", second.Epoch(), oldEpoch+1)
	}
	gotManifest, err := second.GetManifest(manifest.ObjectID, true)
	if err != nil || gotManifest.ObjectID != manifest.ObjectID {
		t.Fatalf("GetManifest: %v", err)
	}
	st, err := second.ObjectState(manifest.ObjectID)
	if err != nil || st != "DELETING" {
		t.Fatalf("state=%q err=%v, want DELETING", st, err)
	}
	cleanup, err := second.PendingCleanup()
	if err != nil || len(cleanup) != 4 {
		t.Fatalf("pending cleanup=%d err=%v, want 4", len(cleanup), err)
	}
	ops, err := second.PendingOperations()
	if err != nil || len(ops) != 2 {
		t.Fatalf("pending ops=%d err=%v, want 2", len(ops), err)
	}
	again, err := second.BeginDeletion(manifest.ObjectID, common.WorkerIDs[:], false)
	if err != nil {
		t.Fatalf("BeginDeletion again: %v", err)
	}
	if !reflect.DeepEqual(again, ops[1]) {
		t.Fatalf("again=%v, want %v", again, ops[1])
	}
	assertAPIError(t, second.RecordReceipt(makeReceipt(pending, nil)), 409, "stale_operation")

	newManifest := makeManifest([]byte("abcdef"), 4)
	if err := second.CreateUpload(newManifest); err != nil {
		t.Fatalf("CreateUpload new: %v", err)
	}
	newOp, err := second.CreatePutIntent(newManifest.ObjectID, newManifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent new: %v", err)
	}
	if newOp["operation_sequence"].(int64) <= deletion["operation_sequence"].(int64) {
		t.Fatalf("sequence did not advance")
	}
	if newOp["controller_epoch"].(int64) != second.Epoch() {
		t.Fatalf("epoch mismatch")
	}
}

func TestDeleteFencesDelayedReceiptsAndHidesObject(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	manifest := setupUpload(t, store, identities)
	op, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent: %v", err)
	}
	deletion, err := store.BeginDeletion(manifest.ObjectID, common.WorkerIDs[:], false)
	if err != nil {
		t.Fatalf("BeginDeletion: %v", err)
	}
	if deletion["operation_sequence"].(int64) <= op["operation_sequence"].(int64) {
		t.Fatalf("deletion sequence <= put sequence")
	}
	assertAPIError(t, store.RecordReceipt(makeReceipt(op, nil)), 409, "stale_operation")
	assertAPIError(t, store.PublishUpload(manifest.ObjectID), 409, "")
	_, err = store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker2", false, false)
	assertAPIError(t, err, 409, "")
	_, err = store.GetManifest(manifest.ObjectID, false)
	assertAPIError(t, err, 404, "")
}

func TestSequencesAreUniqueUnderConcurrentRequests(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	manifest := setupUpload(t, store, identities)

	const total = 32
	results := make(chan map[string]any, total)
	errs := make(chan error, total)

	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			op, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
			if err != nil {
				errs <- err
				return
			}
			results <- op
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CreatePutIntent error: %v", err)
	}

	seenSeq := map[int64]bool{}
	seenID := map[string]bool{}
	for op := range results {
		seenSeq[op["operation_sequence"].(int64)] = true
		seenID[op["operation_id"].(string)] = true
	}
	if len(seenSeq) != total || len(seenID) != total {
		t.Fatalf("seqs=%d ids=%d, want %d", len(seenSeq), len(seenID), total)
	}
	for s := int64(1); s <= total; s++ {
		if !seenSeq[s] {
			t.Fatalf("missing sequence %d", s)
		}
	}
}

func TestOldPlacementCannotReplaceNewerReceipt(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	manifest := setupUpload(t, store, identities)
	oldOp, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent old: %v", err)
	}
	newOp, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent new: %v", err)
	}
	if err := store.RecordReceipt(makeReceipt(newOp, nil)); err != nil {
		t.Fatalf("RecordReceipt new: %v", err)
	}
	assertAPIError(t, store.RecordReceipt(makeReceipt(oldOp, nil)), 409, "stale_operation")
}

func TestWorkerRestartInvalidatesUnpublishedReceipts(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	manifest := setupUpload(t, store, identities)

	for _, chunk := range manifest.Chunks {
		for _, wid := range []string{"worker1", "worker2"} {
			op, err := store.CreatePutIntent(manifest.ObjectID, chunk.ChunkID, wid, false, false)
			if err != nil {
				t.Fatalf("CreatePutIntent: %v", err)
			}
			if err := store.RecordReceipt(makeReceipt(op, nil)); err != nil {
				t.Fatalf("RecordReceipt: %v", err)
			}
		}
	}
	if err := store.Register(common.WorkerRegistration{
		WorkerID:  "worker1",
		StorageID: identities[0].StorageID,
		BootID:    uuid.New(),
	}); err != nil {
		t.Fatalf("Register new boot: %v", err)
	}
	assertAPIError(t, store.PublishUpload(manifest.ObjectID), 409, "incomplete_upload")
}

func TestControllerRestartRequiresRecoveryBeforeUploadPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.sqlite3")
	identities := makeIdentities()

	store1, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 1: %v", err)
	}
	manifest := setupUpload(t, store1, identities)
	for _, chunk := range manifest.Chunks {
		for _, wid := range []string{"worker1", "worker2"} {
			op, err := store1.CreatePutIntent(manifest.ObjectID, chunk.ChunkID, wid, false, false)
			if err != nil {
				t.Fatalf("CreatePutIntent: %v", err)
			}
			if err := store1.RecordReceipt(makeReceipt(op, nil)); err != nil {
				t.Fatalf("RecordReceipt: %v", err)
			}
		}
	}
	_ = store1.Close()

	store2, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 2: %v", err)
	}
	defer store2.Close()

	assertAPIError(t, store2.PublishUpload(manifest.ObjectID), 409, "incomplete_upload")
	st, err := store2.ObjectState(manifest.ObjectID)
	if err != nil || st != "UPLOADING" {
		t.Fatalf("state=%q err=%v, want UPLOADING", st, err)
	}
}

func TestFailedTransactionRollsBackAllRecords(t *testing.T) {
	store := newTestStore(t)
	manifest := makeManifest([]byte("abcdef"), 4)

	injected := errors.New("injected interruption")
	err := store.WithTx(func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(context.Background(), "UPDATE counters SET sequence=99"); err != nil {
			return err
		}
		return injected
	})
	if !errors.Is(err, injected) {
		t.Fatalf("got err=%v, want injected", err)
	}

	if err := store.CreateUpload(manifest); err != nil {
		t.Fatalf("CreateUpload: %v", err)
	}
	if err := store.WithTx(func(conn *sql.Conn) error {
		var seq int64
		if err := conn.QueryRowContext(context.Background(), "SELECT sequence FROM counters").Scan(&seq); err != nil {
			return err
		}
		if seq != 0 {
			t.Fatalf("sequence=%d, want 0", seq)
		}
		_, fkErr := conn.ExecContext(
			context.Background(),
			"INSERT INTO replicas VALUES (?,?,?,?)",
			uuid.NewString(), "worker1", uuid.NewString(), "{}",
		)
		if fkErr == nil {
			t.Fatalf("expected foreign key error, got nil")
		}
		return nil
	}); err != nil {
		t.Fatalf("WithTx check: %v", err)
	}
}
