package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

func unavailableErr(code, message string) *common.APIError {
	return common.NewAPIError(503, code, message)
}

func defaultUnavailableErr() *common.APIError {
	return unavailableErr("storage_unavailable", "Required storage is unavailable")
}

type tempStorageError struct {
	err error
}

func (e tempStorageError) Error() string { return e.err.Error() }
func (e tempStorageError) Unwrap() error { return e.err }

func errorCodeOrType(err error) string {
	if apiErr, ok := common.AsAPIError(err); ok {
		return apiErr.Code
	}
	if errors.Is(err, context.Canceled) {
		return "CancelledError"
	}
	var ts tempStorageError
	if errors.As(err, &ts) {
		return fmt.Sprintf("%T", ts.err)
	}
	return fmt.Sprintf("%T", err)
}

// WorkerResponse represents a bounded HTTP response from a worker.
type WorkerResponse struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// VerifiedDownload owns the anonymous spool file until streaming finishes or fails.
type VerifiedDownload struct {
	file      *os.File
	manifest  common.ObjectMetadata
	release   func()
	headers   http.Header
	closeOnce sync.Once
	closed    atomic.Bool
}

// Read reads from the verified download spool file.
func (v *VerifiedDownload) Read(p []byte) (int, error) {
	return v.file.Read(p)
}

// Close idempotently closes the underlying file and releases temporary quota.
func (v *VerifiedDownload) Close() error {
	var err error
	v.closeOnce.Do(func() {
		if v.file != nil {
			err = v.file.Close()
		}
		v.closed.Store(true)
		if v.release != nil {
			v.release()
		}
	})
	return err
}

// Closed reports whether Close has been executed.
func (v *VerifiedDownload) Closed() bool {
	return v.closed.Load()
}

// Headers returns the response headers including download provenance headers.
func (v *VerifiedDownload) Headers() http.Header {
	return v.headers
}

// ContentType returns the object's content type.
func (v *VerifiedDownload) ContentType() string {
	return v.manifest.ContentType
}

// ContentLength returns the object's size in bytes.
func (v *VerifiedDownload) ContentLength() int64 {
	return v.manifest.SizeBytes
}

// WriteToResponse streams the verified download to w and always closes/releases the spool.
func (v *VerifiedDownload) WriteToResponse(w http.ResponseWriter) error {
	defer v.Close()
	for k, vals := range v.headers {
		for _, val := range vals {
			w.Header().Add(k, val)
		}
	}
	w.Header().Set("Content-Type", v.manifest.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(v.manifest.SizeBytes, 10))
	w.WriteHeader(http.StatusOK)
	buf := make([]byte, 64*1024)
	_, err := io.CopyBuffer(w, v.file, buf)
	return err
}

func defaultNewTempFile(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, "controller-download-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// NewWorkerHTTPClient builds a no-redirect, no-proxy HTTP client configured from cfg.
func NewWorkerHTTPClient(cfg common.ControllerConfig, rt http.RoundTripper) *http.Client {
	if rt == nil {
		rt = &http.Transport{
			Proxy:               nil,
			MaxConnsPerHost:     int(cfg.HTTPMaxConnections),
			MaxIdleConnsPerHost: int(cfg.HTTPMaxConnections),
		}
	}
	return &http.Client{
		Transport:     rt,
		Timeout:       time.Duration(cfg.HTTPTimeoutSeconds * float64(time.Second)),
		CheckRedirect: common.NoRedirect,
	}
}

// Transfers coordinates bounded worker HTTP, inventory reconciliation, uploads, downloads, and deletions.
type Transfers struct {
	store    *MetadataStore
	registry *WorkerRegistry
	config   common.ControllerConfig

	clientMu sync.Mutex
	client   *http.Client

	lock chan struct{}
	wake chan struct{}

	tempMu    sync.Mutex
	tempBytes int64

	errMu                sync.Mutex
	reconciliationErrors map[string]string

	repairs     *Repairs
	NewTempFile func(dir string) (*os.File, error)
}

// NewTransfers constructs a Transfers coordinator.
func NewTransfers(store *MetadataStore, registry *WorkerRegistry, client *http.Client, config common.ControllerConfig) *Transfers {
	t := &Transfers{
		store:                store,
		registry:             registry,
		client:               client,
		config:               config,
		lock:                 make(chan struct{}, 1),
		wake:                 make(chan struct{}, 1),
		reconciliationErrors: map[string]string{},
		NewTempFile:          defaultNewTempFile,
	}
	t.repairs = NewRepairs(t)
	return t
}

// Repairs returns the associated repair coordinator.
func (t *Transfers) Repairs() *Repairs {
	return t.repairs
}

// HTTPClient returns the current HTTP client used for worker calls.
func (t *Transfers) HTTPClient() *http.Client {
	t.clientMu.Lock()
	defer t.clientMu.Unlock()
	return t.client
}

// SetHTTPClient replaces the HTTP client used for worker calls.
func (t *Transfers) SetHTTPClient(client *http.Client) {
	t.clientMu.Lock()
	t.client = client
	t.clientMu.Unlock()
}

// AcquireLock acquires the transfer/reconciliation serialization lock, respecting ctx.
func (t *Transfers) AcquireLock(ctx context.Context) error {
	select {
	case t.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ReleaseLock releases the transfer/reconciliation serialization lock.
func (t *Transfers) ReleaseLock() {
	<-t.lock
}

// Wake signals the background maintenance loop.
func (t *Transfers) Wake() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// TempBytes returns the currently reserved temporary download quota in bytes.
func (t *Transfers) TempBytes() int64 {
	t.tempMu.Lock()
	defer t.tempMu.Unlock()
	return t.tempBytes
}

// ReleaseTemp releases length bytes from the temporary download quota.
func (t *Transfers) ReleaseTemp(length int64) {
	t.tempMu.Lock()
	t.tempBytes -= length
	t.tempMu.Unlock()
}

// ReconciliationErrors returns a copy of current worker reconciliation error codes.
func (t *Transfers) ReconciliationErrors() map[string]string {
	t.errMu.Lock()
	defer t.errMu.Unlock()
	out := make(map[string]string, len(t.reconciliationErrors))
	for k, v := range t.reconciliationErrors {
		out[k] = v
	}
	return out
}

// Request performs a bounded, retried HTTP request to workerID without following redirects.
func (t *Transfers) Request(ctx context.Context, method, workerID, path string, body []byte, headers map[string]string, limit int64) (*WorkerResponse, error) {
	addr, ok := t.config.WorkerAddresses[workerID]
	if !ok {
		return nil, defaultUnavailableErr()
	}
	client := t.HTTPClient()
	attempts := int(t.config.HTTPAttempts)
	timeout := time.Duration(t.config.HTTPTimeoutSeconds * float64(time.Second))

	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(reqCtx, method, addr+path, bodyReader)
		if err != nil {
			cancel()
			return nil, err
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}

		resp, err := client.Do(req)
		if err == nil {
			respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
			_ = resp.Body.Close()
			cancel()

			if readErr == nil {
				if int64(len(respBody)) > limit {
					return nil, unavailableErr("invalid_worker_response", "Worker response exceeds limit")
				}
				if resp.StatusCode < 500 && resp.StatusCode != 429 {
					return &WorkerResponse{
						StatusCode: resp.StatusCode,
						Headers:    resp.Header,
						Body:       respBody,
					}, nil
				}
			} else {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if attempt+1 == attempts {
					return nil, defaultUnavailableErr()
				}
			}
		} else {
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if attempt+1 == attempts {
				return nil, defaultUnavailableErr()
			}
		}

		if attempt+1 < attempts {
			timer := time.NewTimer(time.Duration(50*(attempt+1)) * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			}
		}
	}
	return nil, defaultUnavailableErr()
}

// CheckedChunk reads a chunk from workerID and verifies length, digest, and response headers.
func (t *Transfers) CheckedChunk(ctx context.Context, workerID, generation, chunkID string, length int64, digest string) ([]byte, error) {
	genUUID, err := uuid.Parse(generation)
	if err != nil {
		return nil, err
	}
	headers := common.ChunkReadHeaders{
		Generation:  genUUID,
		SHA256:      digest,
		LengthBytes: length,
	}.ToHeaders()

	resp, err := t.Request(ctx, "GET", workerID, "/internal/chunks/"+chunkID, nil, headers, length)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 ||
		int64(len(resp.Body)) != length ||
		common.HexSHA256(resp.Body) != digest ||
		resp.Headers.Get("X-Chunk-SHA256") != digest ||
		resp.Headers.Get("X-Chunk-Length") != strconv.FormatInt(length, 10) {
		return nil, unavailableErr("chunk_unavailable", "Stored chunk failed integrity or availability checks")
	}
	return resp.Body, nil
}

func mutationHeadersFromOp(op map[string]any) (common.MutationHeaders, error) {
	oid, err := uuid.Parse(op["object_id"].(string))
	if err != nil {
		return common.MutationHeaders{}, err
	}
	gen, err := uuid.Parse(op["generation"].(string))
	if err != nil {
		return common.MutationHeaders{}, err
	}
	opID, err := uuid.Parse(op["operation_id"].(string))
	if err != nil {
		return common.MutationHeaders{}, err
	}
	opEpoch, _ := op["controller_epoch"].(int64)
	opSeq, _ := op["operation_sequence"].(int64)
	return common.MutationHeaders{
		ObjectID:        oid,
		Generation:      gen,
		OperationID:     opID,
		ControllerEpoch: opEpoch,
		OperationSeq:    opSeq,
	}, nil
}

// WriteChunk writes a chunk to a worker, verifies the ChunkReceipt, and records durability.
func (t *Transfers) WriteChunk(ctx context.Context, op map[string]any, data []byte, token *ReconciliationToken, requireHealthy bool) error {
	workerID, _ := op["worker_id"].(string)
	chunkID, _ := op["chunk_id"].(string)
	currentTok, err := t.registry.ReconciliationToken(workerID)
	if err != nil {
		return err
	}
	if token == nil || currentTok == nil || *currentTok != *token {
		return unavailableErr("stale_operation", "Worker changed before chunk write")
	}

	mut, err := mutationHeadersFromOp(op)
	if err != nil {
		return err
	}
	opSeq := mut.OperationSeq
	sha, _ := op["sha256"].(string)
	lengthBytes, _ := op["length_bytes"].(int64)

	headers := common.ChunkPutHeaders{
		MutationHeaders: mut,
		SHA256:          sha,
		LengthBytes:     lengthBytes,
	}.ToHeaders()
	headers["Content-Type"] = "application/octet-stream"

	resp, err := t.Request(ctx, "PUT", workerID, "/internal/chunks/"+chunkID, data, headers, 64*1024)
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return unavailableErr("write_failed", "Worker did not confirm durable storage")
	}
	var receipt common.ChunkReceipt
	if err := common.DecodeModel(resp.Body, &receipt); err != nil {
		return unavailableErr("invalid_receipt", "Invalid worker storage receipt")
	}
	if receipt.OperationID.String() != op["operation_id"] {
		return unavailableErr("invalid_receipt", "Receipt belongs to another operation")
	}

	tokenAfter, err := t.registry.ReconciliationToken(workerID)
	if err != nil {
		return err
	}
	isHealthy := true
	if requireHealthy {
		isHealthy, err = t.registry.IsEligible(workerID)
		if err != nil {
			return err
		}
	}
	if tokenAfter == nil || *tokenAfter != *token || !isHealthy {
		return unavailableErr("stale_operation", "Worker changed during chunk write")
	}

	if err := t.store.RecordReceipt(receipt); err != nil {
		if _, isAPI := common.AsAPIError(err); isAPI {
			return unavailableErr("invalid_receipt", "Storage receipt does not match current intent")
		}
		return err
	}
	if err := t.registry.ConsumeCapacity(workerID, int64(len(data))); err != nil {
		return err
	}

	_, _ = t.store.LogEvent(
		"controller.transfers",
		"INFO",
		"CHUNK_WRITTEN",
		fmt.Sprintf(
			"Durable chunk %s (object %s, %d bytes) written to %s (op_seq=%d)",
			chunkID, op["object_id"], len(data), workerID, opSeq,
		),
		LogEventOptions{
			ObjectID:            op["object_id"].(string),
			ChunkID:             chunkID,
			WorkerID:            workerID,
			DestinationWorkerID: workerID,
			Details: map[string]any{
				"length_bytes":       len(data),
				"sha256":             sha,
				"operation_id":       op["operation_id"],
				"operation_sequence": opSeq,
			},
		},
	)
	return nil
}

// CleanupWorker sends pending tombstone requests to workerID and records acknowledgements.
func (t *Transfers) CleanupWorker(ctx context.Context, workerID string, token ReconciliationToken, objectID *uuid.UUID) error {
	pending, err := t.store.PendingCleanup()
	if err != nil {
		return err
	}
	for _, need := range pending {
		needWorker, _ := need["worker_id"].(string)
		needObj, _ := need["object_id"].(string)
		if needWorker != workerID || (objectID != nil && needObj != objectID.String()) {
			continue
		}
		oid, err := uuid.Parse(needObj)
		if err != nil {
			return err
		}
		op, err := t.store.CleanupIntent(oid)
		if err != nil {
			return err
		}
		mut, err := mutationHeadersFromOp(op)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(common.TombstoneRequest{
			Generation:      mut.Generation,
			OperationID:     mut.OperationID,
			ControllerEpoch: mut.ControllerEpoch,
			OperationSeq:    mut.OperationSeq,
		})
		if err != nil {
			return err
		}
		resp, err := t.Request(
			ctx,
			"POST",
			workerID,
			fmt.Sprintf("/internal/objects/%s/tombstone", op["object_id"]),
			payload,
			map[string]string{"Content-Type": "application/json"},
			64*1024,
		)
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 {
			return unavailableErr("cleanup_pending", "Worker cleanup is pending")
		}
		var receipt common.TombstoneReceipt
		if err := common.DecodeModel(resp.Body, &receipt); err != nil {
			return unavailableErr("invalid_receipt", "Invalid worker cleanup receipt")
		}
		curTok, err := t.registry.ReconciliationToken(workerID)
		if err != nil {
			return err
		}
		if receipt.WorkerID != workerID ||
			receipt.StorageID.String() != token.StorageID ||
			receipt.BootID.String() != token.BootID ||
			curTok == nil || *curTok != token {
			return unavailableErr("stale_operation", "Worker changed during cleanup")
		}
		if err := t.store.AcknowledgeCleanup(receipt); err != nil {
			return err
		}
	}
	return nil
}

// Delete hides and tombstones objectID immediately, then attempts cleanup across all four workers.
func (t *Transfers) Delete(ctx context.Context, objectID uuid.UUID) error {
	// Hide and fence before waiting for transfers/maintenance. This also
	// prevents a delayed PUT receipt from committing while DELETE is queued.
	if _, err := t.store.BeginDeletion(objectID, common.WorkerIDs[:], true); err != nil {
		return err
	}
	t.Wake()

	if err := t.AcquireLock(ctx); err != nil {
		return err
	}
	defer t.ReleaseLock()

	for _, workerID := range common.WorkerIDs {
		token, err := t.registry.ReconciliationToken(workerID)
		if err != nil {
			return err
		}
		if token == nil {
			continue
		}
		if err := t.CleanupWorker(ctx, workerID, *token, &objectID); err != nil {
			if _, isAPI := common.AsAPIError(err); isAPI {
				// A worker conflict or an invalid/stale receipt is not a
				// public client conflict. Retain cleanup and try every worker.
				t.registry.Invalidate(workerID)
			} else {
				return err
			}
		}
	}
	state, err := t.store.ObjectState(objectID)
	if err != nil {
		return err
	}
	if state != "DELETED" {
		return unavailableErr("deletion_pending", "Object is hidden; worker cleanup is pending")
	}
	return nil
}

// Reconcile cleans up pending tombstones and verifies workerID's chunk inventory before marking it HEALTHY.
func (t *Transfers) Reconcile(ctx context.Context, workerID string) error {
	token, err := t.registry.ReconciliationToken(workerID)
	if err != nil {
		return err
	}
	if token == nil {
		return nil
	}
	if err := t.CleanupWorker(ctx, workerID, *token, nil); err != nil {
		return err
	}

	resp, err := t.Request(ctx, "GET", workerID, fmt.Sprintf("/internal/workers/%s/chunks", workerID), nil, nil, t.config.InventoryMaxBytes)
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return unavailableErr("inventory_unavailable", "Worker inventory is unavailable")
	}
	var inventory common.WorkerInventory
	if err := common.DecodeModel(resp.Body, &inventory); err != nil {
		return unavailableErr("invalid_inventory", "Invalid worker inventory")
	}
	if inventory.WorkerID != workerID ||
		inventory.StorageID.String() != token.StorageID ||
		inventory.BootID.String() != token.BootID {
		return unavailableErr("identity_conflict", "Inventory identity differs from registration")
	}

	entries := make(map[string]common.InventoryChunk, len(inventory.Chunks))
	for _, c := range inventory.Chunks {
		entries[c.ChunkID.String()] = c
	}
	placementRows, err := t.store.WorkerPlacements(workerID)
	if err != nil {
		return err
	}
	placements := make(map[string]map[string]any, len(placementRows))
	for _, p := range placementRows {
		cid, _ := p["chunk_id"].(string)
		placements[cid] = p
	}

	for _, entry := range inventory.Chunks {
		seq := entry.OperationSeq
		authority, err := t.store.InventoryAuthority(entry.ChunkID, workerID, &seq)
		if err != nil {
			return err
		}
		if authority == nil {
			return unavailableErr("identity_conflict", "Inventory contains an unowned placement")
		}
		// Cleanup must remove catalog entries as well as data before eligibility.
		if authority["state"] != "ACTIVE" {
			return unavailableErr("cleanup_pending", "Inventory still contains incomplete or deleted data")
		}
		if entry.ObjectID.String() != authority["object_id"] ||
			entry.Generation.String() != authority["generation"] ||
			entry.LengthBytes != authority["size_bytes"] ||
			entry.ExpectedSHA256 != authority["sha256"] ||
			entry.OperationSeq != authority["operation_sequence"] {
			_ = t.store.PlacementFault(entry.ChunkID, workerID, "inventory_conflict")
			return unavailableErr("identity_conflict", "Inventory conflicts with authoritative intent")
		}
		placement, hasPlacement := placements[entry.ChunkID.String()]
		if !hasPlacement || placement["operation_sequence"] != entry.OperationSeq {
			pendingRepair, _ := authority["pending_repair"].(int64)
			if pendingRepair == 0 {
				return unavailableErr("uncommitted_placement", "Uncommitted placement needs recovery")
			}
			if err := t.repairs.RecoverWrite(ctx, authority, workerID, *token); err != nil {
				return err
			}
		}
	}

	placementRows, err = t.store.WorkerPlacements(workerID)
	if err != nil {
		return err
	}
	placements = make(map[string]map[string]any, len(placementRows))
	placementIDs := make([]string, 0, len(placementRows))
	for _, p := range placementRows {
		cid, _ := p["chunk_id"].(string)
		placements[cid] = p
		placementIDs = append(placementIDs, cid)
	}
	sort.Strings(placementIDs)

	verified := []string{}
	faulty := []string{}
	for _, cid := range placementIDs {
		placement := placements[cid]
		if placement["state"] != "ACTIVE" {
			continue
		}
		if _, ok := entries[cid]; !ok {
			cidUUID, _ := uuid.Parse(cid)
			_ = t.store.PlacementFault(cidUUID, workerID, "inventory_missing")
			faulty = append(faulty, cid)
			continue
		}
		gen, _ := placement["generation"].(string)
		sizeBytes, _ := placement["size_bytes"].(int64)
		sha, _ := placement["sha256"].(string)
		if _, err := t.CheckedChunk(ctx, workerID, gen, cid, sizeBytes, sha); err != nil {
			if _, isAPI := common.AsAPIError(err); isAPI {
				cidUUID, _ := uuid.Parse(cid)
				_ = t.store.PlacementFault(cidUUID, workerID, "reconciliation_read_failed")
				faulty = append(faulty, cid)
				continue
			}
			return err
		}
		verified = append(verified, cid)
	}

	curTok, err := t.registry.ReconciliationToken(workerID)
	if err != nil {
		return err
	}
	if curTok == nil || *curTok != *token {
		return unavailableErr("stale_operation", "Worker changed during reconciliation")
	}
	pendingCleanup, err := t.store.PendingCleanup()
	if err != nil {
		return err
	}
	for _, n := range pendingCleanup {
		if n["worker_id"] == workerID {
			return unavailableErr("cleanup_pending", "New cleanup must finish before reconciliation")
		}
	}
	if err := t.store.ConfirmPlacements(workerID, verified); err != nil {
		return err
	}
	marked, err := t.registry.MarkReconciled(workerID, *token)
	if err != nil {
		return err
	}
	if !marked {
		return unavailableErr("stale_operation", "Worker changed during reconciliation")
	}

	_, _ = t.store.LogEvent(
		"controller.transfers",
		"INFO",
		"WORKER_RECONCILED",
		fmt.Sprintf("Worker %s reconciled and marked HEALTHY (verified_chunks=%d, faulty_chunks=%d)", workerID, len(verified), len(faulty)),
		LogEventOptions{
			WorkerID: workerID,
			Details: map[string]any{
				"verified_chunks": len(verified),
				"faulty_chunks":   faulty,
			},
		},
	)
	return nil
}

// MaintenanceOnce runs one reconciliation pass over non-healthy or cleanup-pending workers.
func (t *Transfers) MaintenanceOnce(ctx context.Context) error {
	if err := t.AcquireLock(ctx); err != nil {
		return err
	}
	defer t.ReleaseLock()

	workers, err := t.registry.Snapshot()
	if err != nil {
		return err
	}
	for _, worker := range workers {
		workerID, _ := worker["worker_id"].(string)
		st, _ := worker["state"].(common.WorkerState)
		if st == common.StateHealthy {
			pendingCleanup, err := t.store.PendingCleanup()
			if err != nil {
				return err
			}
			hasCleanup := false
			for _, n := range pendingCleanup {
				if n["worker_id"] == workerID {
					hasCleanup = true
					break
				}
			}
			if !hasCleanup {
				continue
			}
		}

		if err := t.Reconcile(ctx, workerID); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			t.registry.Invalidate(workerID)
			code := "invalid_receipt"
			if apiErr, ok := common.AsAPIError(err); ok {
				code = apiErr.Code
			}
			t.errMu.Lock()
			prev, hadPrev := t.reconciliationErrors[workerID]
			t.reconciliationErrors[workerID] = code
			t.errMu.Unlock()
			if !hadPrev || prev != code {
				_, _ = t.store.LogEvent(
					"controller.transfers",
					"WARNING",
					"WORKER_RECONCILIATION_FAILED",
					fmt.Sprintf("Worker %s reconciliation failed (%s)", workerID, code),
					LogEventOptions{
						WorkerID: workerID,
						Details:  map[string]any{"error_code": code},
					},
				)
			}
		} else {
			t.errMu.Lock()
			delete(t.reconciliationErrors, workerID)
			t.errMu.Unlock()
		}
	}
	return nil
}

// Run runs background worker reconciliation and periodic chunk repairs until ctx is cancelled.
func (t *Transfers) Run(ctx context.Context) {
	interval := time.Duration(t.config.ReconciliationIntervalSeconds * float64(time.Second))
	nextRepair := time.Now().Add(interval)
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-t.wake:
		default:
		}

		if err := t.MaintenanceOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("Controller reconciliation pass failed; retaining pending work: %v", err)
			nextRepair = time.Now().Add(interval)
		} else if !time.Now().Before(nextRepair) {
			if err := t.AcquireLock(ctx); err != nil {
				return
			}
			err := t.repairs.RunOnce(ctx)
			t.ReleaseLock()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Controller repair pass failed; retaining pending work: %v", err)
			}
			nextRepair = time.Now().Add(interval)
		}

		waitDur := time.Until(nextRepair)
		if waitDur < 0 {
			waitDur = 0
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-t.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// SelectPair chooses two distinct HEALTHY workers with at least length free bytes using round-robin rotation.
func (t *Transfers) SelectPair(length int64) ([]string, error) {
	cursor, err := t.store.NextPlacementCursor()
	if err != nil {
		return nil, err
	}
	workers, err := t.registry.Snapshot()
	if err != nil {
		return nil, err
	}
	eligible := map[string]bool{}
	for _, w := range workers {
		wid, _ := w["worker_id"].(string)
		st, _ := w["state"].(common.WorkerState)
		freeBytes, hasFree := w["free_bytes"].(int64)
		if st == common.StateHealthy && hasFree && freeBytes >= length {
			eligible[wid] = true
		}
	}
	pair := make([]string, 0, 2)
	for i := 0; i < 4; i++ {
		wid := common.WorkerIDs[(cursor+i)%4]
		if eligible[wid] {
			pair = append(pair, wid)
			if len(pair) == 2 {
				break
			}
		}
	}
	if len(pair) != 2 {
		return nil, unavailableErr("insufficient_capacity", "Two eligible workers with capacity are required")
	}
	return pair, nil
}

// Upload streams chunks from a disk-spooled file, replicates them to pairs of workers, and publishes the object.
func (t *Transfers) Upload(ctx context.Context, file io.ReadSeeker, filename, contentType string, metadata map[string]any) (common.ObjectMetadata, error) {
	if err := t.AcquireLock(ctx); err != nil {
		return common.ObjectMetadata{}, err
	}
	defer t.ReleaseLock()

	chunkSize := t.config.ChunkSizeBytes
	buf := make([]byte, chunkSize)
	var chunks []common.ChunkMetadata
	var size int64
	digest := sha256.New()

	for {
		n, readErr := io.ReadFull(file, buf)
		if n > 0 {
			chunkData := buf[:n]
			size += int64(n)
			if size > t.config.UploadMaxBytes {
				return common.ObjectMetadata{}, common.NewAPIError(400, "invalid_request", "Upload exceeds configured size limit")
			}
			_, _ = digest.Write(chunkData)
			chunks = append(chunks, common.ChunkMetadata{
				ChunkID:   uuid.New(),
				Ordinal:   int64(len(chunks)),
				SizeBytes: int64(n),
				SHA256:    common.HexSHA256(chunkData),
				Locations: []string{},
			})
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			return common.ObjectMetadata{}, readErr
		}
	}
	if chunks == nil {
		chunks = []common.ChunkMetadata{}
	}
	if filename == "" {
		filename = "object"
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if metadata == nil {
		metadata = map[string]any{}
	}
	now := common.Now()
	manifest := common.ObjectMetadata{
		ObjectID:         uuid.New(),
		Generation:       uuid.New(),
		Name:             filename,
		SizeBytes:        size,
		ContentType:      contentType,
		CreatedAt:        now,
		ModifiedAt:       now,
		Checksum:         common.Checksum{Algorithm: "sha256", Value: hex.EncodeToString(digest.Sum(nil))},
		ChunkSizeBytes:   chunkSize,
		ChunkCount:       int64(len(chunks)),
		MetadataRevision: 1,
		CustomMetadata:   metadata,
		Chunks:           chunks,
	}
	if err := manifest.Validate(); err != nil {
		return common.ObjectMetadata{}, common.NewAPIError(400, "invalid_request", "Invalid upload metadata")
	}

	if err := t.store.CreateUpload(manifest); err != nil {
		return common.ObjectMetadata{}, err
	}
	_, _ = t.store.LogEvent(
		"controller.transfers",
		"INFO",
		"UPLOAD_STARTED",
		fmt.Sprintf("Upload started for object %s (%s, %d bytes, %d chunks)", manifest.ObjectID, manifest.Name, manifest.SizeBytes, manifest.ChunkCount),
		LogEventOptions{
			ObjectID: manifest.ObjectID.String(),
			Details: map[string]any{
				"name":        manifest.Name,
				"size_bytes":  manifest.SizeBytes,
				"chunk_count": manifest.ChunkCount,
				"sha256":      manifest.Checksum.Value,
			},
		},
	)

	uploadErr := func() error {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		for _, chunk := range chunks {
			chunkBuf := make([]byte, chunk.SizeBytes)
			n, err := io.ReadFull(file, chunkBuf)
			if err != nil && err != io.ErrUnexpectedEOF {
				return err
			}
			if int64(n) != chunk.SizeBytes || common.HexSHA256(chunkBuf[:n]) != chunk.SHA256 {
				return unavailableErr("upload_changed", "Upload changed during transfer")
			}
			pair, err := t.SelectPair(chunk.SizeBytes)
			if err != nil {
				return err
			}
			for _, workerID := range pair {
				token, err := t.registry.ReconciliationToken(workerID)
				if err != nil {
					return err
				}
				op, err := t.store.CreatePutIntent(manifest.ObjectID, chunk.ChunkID, workerID, false, false)
				if err != nil {
					return err
				}
				if err := t.WriteChunk(ctx, op, chunkBuf[:n], token, true); err != nil {
					return err
				}
			}
		}

		completed, err := t.store.GetManifest(manifest.ObjectID, true)
		if err != nil {
			return err
		}
		eligibleList, err := t.registry.EligibleWorkerIDs()
		if err != nil {
			return err
		}
		eligible := make(map[string]bool, len(eligibleList))
		for _, w := range eligibleList {
			eligible[w] = true
		}
		faults, err := t.store.FaultyPlacements()
		if err != nil {
			return err
		}
		for _, c := range completed.Chunks {
			for _, w := range c.Locations {
				if !eligible[w] || faults[PlacementKey{ChunkID: c.ChunkID.String(), WorkerID: w}] {
					return unavailableErr("stale_operation", "Placement eligibility changed before publication")
				}
			}
		}
		return t.store.PublishUpload(manifest.ObjectID)
	}()

	if uploadErr != nil {
		_, _ = t.store.LogEvent(
			"controller.transfers",
			"WARNING",
			"UPLOAD_ABORTED",
			fmt.Sprintf("Upload aborted for object %s (%s)", manifest.ObjectID, errorCodeOrType(uploadErr)),
			LogEventOptions{
				ObjectID: manifest.ObjectID.String(),
				Details:  map[string]any{"error": errorCodeOrType(uploadErr)},
			},
		)
		_, _ = t.store.BeginDeletion(manifest.ObjectID, common.WorkerIDs[:], false)
		if workers, err := t.store.Workers(); err == nil {
			for _, w := range workers {
				if wid, ok := w["worker_id"].(string); ok {
					t.registry.Invalidate(wid)
				}
			}
		}
		t.Wake()
		return common.ObjectMetadata{}, uploadErr
	}

	return t.store.GetManifest(manifest.ObjectID, false)
}

// Download verifies every chunk and the complete object into an unlinked spool file, returning a VerifiedDownload.
func (t *Transfers) Download(ctx context.Context, objectID uuid.UUID) (*VerifiedDownload, error) {
	if err := t.AcquireLock(ctx); err != nil {
		return nil, err
	}
	defer t.ReleaseLock()

	manifest, err := t.store.GetManifest(objectID, false)
	if err != nil {
		return nil, err
	}

	t.tempMu.Lock()
	if t.tempBytes+manifest.SizeBytes > t.config.DownloadTempQuotaBytes {
		t.tempMu.Unlock()
		return nil, unavailableErr("temporary_capacity", "Download temporary storage quota is exhausted")
	}
	t.tempBytes += manifest.SizeBytes
	t.tempMu.Unlock()

	_, _ = t.store.LogEvent(
		"controller.transfers",
		"INFO",
		"DOWNLOAD_STARTED",
		fmt.Sprintf("Download started for object %s (%s, %d bytes, %d chunks)", manifest.ObjectID, manifest.Name, manifest.SizeBytes, manifest.ChunkCount),
		LogEventOptions{
			ObjectID: manifest.ObjectID.String(),
			Details: map[string]any{
				"name":        manifest.Name,
				"size_bytes":  manifest.SizeBytes,
				"chunk_count": manifest.ChunkCount,
			},
		},
	)

	var file *os.File
	downloadResult, dlErr := func() (*VerifiedDownload, error) {
		var err error
		file, err = t.NewTempFile(t.config.TemporaryDirectory)
		if err != nil {
			return nil, tempStorageError{err: err}
		}

		digest := sha256.New()
		var written int64
		chunkIDs := make([]string, len(manifest.Chunks))
		for i, c := range manifest.Chunks {
			chunkIDs[i] = c.ChunkID.String()
		}
		repairMap, err := t.store.PlacementRepairMap(chunkIDs)
		if err != nil {
			return nil, err
		}

		chunkSources := make([]map[string]any, 0, len(manifest.Chunks))
		for _, chunk := range manifest.Chunks {
			var data []byte
			chosenWorker := ""
			faults, err := t.store.FaultyPlacements()
			if err != nil {
				return nil, err
			}

			orderedLocations := make([]string, len(chunk.Locations))
			copy(orderedLocations, chunk.Locations)
			sort.Slice(orderedLocations, func(i, j int) bool {
				_, repI := repairMap[PlacementKey{ChunkID: chunk.ChunkID.String(), WorkerID: orderedLocations[i]}]
				_, repJ := repairMap[PlacementKey{ChunkID: chunk.ChunkID.String(), WorkerID: orderedLocations[j]}]
				if repI != repJ {
					return repI
				}
				return orderedLocations[i] < orderedLocations[j]
			})

			for _, workerID := range orderedLocations {
				isEligible, err := t.registry.IsEligible(workerID)
				if err != nil {
					return nil, err
				}
				if !isEligible || faults[PlacementKey{ChunkID: chunk.ChunkID.String(), WorkerID: workerID}] {
					continue
				}
				token, err := t.registry.ReconciliationToken(workerID)
				if err != nil {
					return nil, err
				}
				candidate, err := t.CheckedChunk(ctx, workerID, manifest.Generation.String(), chunk.ChunkID.String(), chunk.SizeBytes, chunk.SHA256)
				if err != nil {
					if apiErr, isAPI := common.AsAPIError(err); isAPI {
						_, _ = t.store.LogEvent(
							"controller.transfers",
							"WARNING",
							"DOWNLOAD_CHUNK_READ_FAILED",
							fmt.Sprintf("Failed reading chunk %d (%s) from %s (%s); attempting fallback replica", chunk.Ordinal, chunk.ChunkID, workerID, apiErr.Code),
							LogEventOptions{
								ObjectID: manifest.ObjectID.String(),
								ChunkID:  chunk.ChunkID.String(),
								WorkerID: workerID,
								Details: map[string]any{
									"ordinal":    chunk.Ordinal,
									"error_code": apiErr.Code,
								},
							},
						)
						_ = t.store.PlacementFault(chunk.ChunkID, workerID, "download_read_failed")
						continue
					}
					return nil, err
				}
				stillEligible, err := t.registry.IsEligible(workerID)
				if err != nil {
					return nil, err
				}
				tokenAfter, err := t.registry.ReconciliationToken(workerID)
				if err != nil {
					return nil, err
				}
				if !stillEligible || token == nil || tokenAfter == nil || *tokenAfter != *token {
					continue
				}
				data = candidate
				chosenWorker = workerID
				break
			}

			if chosenWorker == "" {
				return nil, unavailableErr("no_valid_copy", "No valid copy of a required chunk is readable")
			}

			repairInfo, hasRepair := repairMap[PlacementKey{ChunkID: chunk.ChunkID.String(), WorkerID: chosenWorker}]
			var repairedFrom any
			var repairedAt any
			var repairReason any
			var srcWorkerStr string
			if hasRepair {
				repairedFrom = repairInfo["source_worker_id"]
				repairedAt = repairInfo["repaired_at"]
				repairReason = repairInfo["reason"]
				if s, ok := repairedFrom.(string); ok {
					srcWorkerStr = s
				}
			}
			avail := make([]string, len(chunk.Locations))
			copy(avail, chunk.Locations)
			sourceEntry := map[string]any{
				"ordinal":             chunk.Ordinal,
				"chunk_id":            chunk.ChunkID.String(),
				"worker_id":           chosenWorker,
				"repaired":            hasRepair,
				"repaired_from":       repairedFrom,
				"repaired_at":         repairedAt,
				"repair_reason":       repairReason,
				"available_locations": avail,
			}
			chunkSources = append(chunkSources, sourceEntry)

			var readMsg string
			if hasRepair {
				fromLabel := "recovery"
				if srcWorkerStr != "" {
					fromLabel = srcWorkerStr
				}
				readMsg = fmt.Sprintf(
					"Download chunk %d (%s) built from REPAIRED copy on %s (repaired from %s, reason=%v, repaired_at=%v)",
					chunk.Ordinal, chunk.ChunkID, chosenWorker, fromLabel, repairReason, repairedAt,
				)
			} else {
				readMsg = fmt.Sprintf("Download chunk %d (%s) built from original replica on %s", chunk.Ordinal, chunk.ChunkID, chosenWorker)
			}
			_, _ = t.store.LogEvent(
				"controller.transfers",
				"INFO",
				"DOWNLOAD_CHUNK_READ",
				readMsg,
				LogEventOptions{
					ObjectID:       manifest.ObjectID.String(),
					ChunkID:        chunk.ChunkID.String(),
					WorkerID:       chosenWorker,
					SourceWorkerID: srcWorkerStr,
					Details:        sourceEntry,
				},
			)

			n, err := file.Write(data)
			if err != nil {
				return nil, tempStorageError{err: err}
			}
			written += int64(n)
			_, _ = digest.Write(data)
		}

		if written != manifest.SizeBytes || hex.EncodeToString(digest.Sum(nil)) != manifest.Checksum.Value {
			return nil, unavailableErr("object_corrupt", "Complete object verification failed")
		}
		state, err := t.store.ObjectState(objectID)
		if err != nil {
			return nil, err
		}
		if state != "ACTIVE" {
			return nil, common.NewAPIError(404, "object_not_found", "Object not found")
		}

		var repairedUsed []map[string]any
		for _, s := range chunkSources {
			if b, _ := s["repaired"].(bool); b {
				repairedUsed = append(repairedUsed, s)
			}
		}
		var summary string
		if len(repairedUsed) > 0 {
			parts := make([]string, 0, len(repairedUsed))
			for _, s := range repairedUsed {
				fromLabel := "recovery"
				if rf, ok := s["repaired_from"].(string); ok && rf != "" {
					fromLabel = rf
				}
				parts = append(parts, fmt.Sprintf(
					"chunk %v (%v) from %v (repaired from %s, reason=%v)",
					s["ordinal"], s["chunk_id"], s["worker_id"], fromLabel, s["repair_reason"],
				))
			}
			summary = fmt.Sprintf("Built using %d/%d REPAIRED chunk(s): %s", len(repairedUsed), len(chunkSources), strings.Join(parts, "; "))
		} else {
			summary = fmt.Sprintf("Built using %d/%d original replica chunk(s) (no repaired chunks used)", len(chunkSources), len(chunkSources))
		}

		logID, err := t.store.LogEvent(
			"controller.transfers",
			"INFO",
			"DOWNLOAD_COMPLETED",
			fmt.Sprintf("Download verified for object %s (%s): %s", manifest.ObjectID, manifest.Name, summary),
			LogEventOptions{
				ObjectID: manifest.ObjectID.String(),
				Details: map[string]any{
					"name":                 manifest.Name,
					"size_bytes":           manifest.SizeBytes,
					"sha256":               manifest.Checksum.Value,
					"used_repaired_chunks": len(repairedUsed) > 0,
					"repaired_chunk_count": len(repairedUsed),
					"total_chunks":         len(chunkSources),
					"summary":              summary,
					"chunk_sources":        chunkSources,
				},
			},
		)
		if err != nil {
			return nil, err
		}

		usedStr := "false"
		if len(repairedUsed) > 0 {
			usedStr = "true"
		}
		sanitizedSummary := strings.ReplaceAll(strings.ReplaceAll(summary, "\r", " "), "\n", " ")
		if len(sanitizedSummary) > 512 {
			n := 512
			for n > 0 && !utf8.RuneStart(sanitizedSummary[n]) {
				n--
			}
			sanitizedSummary = sanitizedSummary[:n]
		}

		extraHeaders := http.Header{}
		extraHeaders.Set("X-Download-Used-Repaired-Chunk", usedStr)
		extraHeaders.Set("X-Download-Log-ID", strconv.FormatInt(logID, 10))
		extraHeaders.Set("X-Download-Summary", sanitizedSummary)

		srcBytes, err := common.CompactJSON(chunkSources)
		if err != nil {
			return nil, err
		}
		if len(srcBytes) <= 4096 {
			extraHeaders.Set("X-Download-Chunk-Sources", string(srcBytes))
		} else {
			extraHeaders.Set("X-Download-Chunk-Sources-Truncated", "true")
		}

		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return nil, tempStorageError{err: err}
		}
		return &VerifiedDownload{
			file:     file,
			manifest: manifest,
			release:  func() { t.ReleaseTemp(manifest.SizeBytes) },
			headers:  extraHeaders,
		}, nil
	}()

	if dlErr != nil {
		if file != nil {
			_ = file.Close()
		}
		t.ReleaseTemp(manifest.SizeBytes)
		_, _ = t.store.LogEvent(
			"controller.transfers",
			"WARNING",
			"DOWNLOAD_FAILED",
			fmt.Sprintf("Download failed for object %s: %s", manifest.ObjectID, errorCodeOrType(dlErr)),
			LogEventOptions{
				ObjectID: manifest.ObjectID.String(),
				Details:  map[string]any{"error": errorCodeOrType(dlErr)},
			},
		)
		var tsErr tempStorageError
		if errors.As(dlErr, &tsErr) {
			return nil, unavailableErr("temporary_storage_unavailable", "Download temporary storage failed")
		}
		return nil, dlErr
	}

	return downloadResult, nil
}
