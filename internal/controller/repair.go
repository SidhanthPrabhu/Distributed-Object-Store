package controller

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

type repairJob struct {
	chunk      map[string]any
	placements []map[string]any
	available  []map[string]any
}

type repairFailure struct {
	attempts int
	retryAt  float64
	status   map[string]any
}

// Repairs handles serial restoration and excess-copy cleanup using trusted manifests.
type Repairs struct {
	transfers *Transfers
	store     *MetadataStore
	registry  *WorkerRegistry
	Clock     func() float64

	mu       sync.Mutex
	cursor   string
	failures map[string]repairFailure
	running  map[string]any
}

// NewRepairs creates a Repairs coordinator bound to transfers.
func NewRepairs(transfers *Transfers) *Repairs {
	clock := defaultMonotonicClock
	if transfers.registry != nil && transfers.registry.Clock != nil {
		clock = transfers.registry.Clock
	}
	return &Repairs{
		transfers: transfers,
		store:     transfers.store,
		registry:  transfers.registry,
		Clock:     clock,
		failures:  map[string]repairFailure{},
	}
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (r *Repairs) setRunningField(key string, val any) {
	r.mu.Lock()
	if r.running != nil {
		r.running[key] = val
	}
	r.mu.Unlock()
}

// Snapshot computes current worker health and repair/trim jobs from active chunk placements.
func (r *Repairs) Snapshot() (map[string]map[string]any, map[string]map[string]any, map[string]repairJob, error) {
	workerList, err := r.registry.Snapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	workers := make(map[string]map[string]any, len(workerList))
	healthy := map[string]map[string]any{}
	for _, w := range workerList {
		wid, _ := w["worker_id"].(string)
		workers[wid] = w
		if st, ok := w["state"].(common.WorkerState); ok && st == common.StateHealthy {
			healthy[wid] = w
		}
	}

	rows, err := r.store.ActiveChunkPlacements()
	if err != nil {
		return nil, nil, nil, err
	}
	chunks := map[string][]map[string]any{}
	for _, row := range rows {
		cid, _ := row["chunk_id"].(string)
		chunks[cid] = append(chunks[cid], row)
	}

	jobs := map[string]repairJob{}
	for cid, cRows := range chunks {
		var placements []map[string]any
		var available []map[string]any
		for _, p := range cRows {
			wid, hasWid := p["worker_id"].(string)
			if !hasWid || wid == "" {
				continue
			}
			placements = append(placements, p)
			if _, isHealthy := healthy[wid]; isHealthy && p["reason"] == nil && p["retirement_id"] == nil {
				available = append(available, p)
			}
		}
		if len(available) < 2 || len(placements) > 2 {
			jobs[cid] = repairJob{
				chunk:      cRows[0],
				placements: placements,
				available:  available,
			}
		}
	}
	return workers, healthy, jobs, nil
}

// Status returns worker states, replication deficits, active/queued/blocked repairs, and recent repairs.
func (r *Repairs) Status() (map[string]any, error) {
	workers, _, jobs, err := r.Snapshot()
	if err != nil {
		return nil, err
	}
	recentRepairs, err := r.store.ListRepairs(common.RepairFilter{Limit: 20})
	if err != nil {
		return nil, err
	}

	cids := make([]string, 0, len(jobs))
	for cid := range jobs {
		cids = append(cids, cid)
	}
	sort.Strings(cids)

	r.mu.Lock()
	runningCopy := cloneMap(r.running)
	failuresCopy := make(map[string]map[string]any, len(r.failures))
	for cid, f := range r.failures {
		failuresCopy[cid] = cloneMap(f.status)
	}
	r.mu.Unlock()

	deficits := []map[string]any{}
	repairs := []map[string]any{}
	for _, cid := range cids {
		job := jobs[cid]
		if len(job.available) < 2 {
			deficits = append(deficits, map[string]any{
				"chunk_id":             cid,
				"available_copy_count": len(job.available),
			})
		}
		if runningCopy != nil && runningCopy["chunk_id"] == cid {
			repairs = append(repairs, runningCopy)
		} else if failStatus, ok := failuresCopy[cid]; ok {
			repairs = append(repairs, failStatus)
		} else {
			repairs = append(repairs, map[string]any{
				"chunk_id":     cid,
				"state":        "queued",
				"source":       nil,
				"destination":  nil,
				"error_reason": nil,
			})
		}
	}

	workersOut := make([]map[string]any, 0, len(common.WorkerIDs))
	for _, w := range common.WorkerIDs {
		if existing, ok := workers[w]; ok {
			workersOut = append(workersOut, existing)
		} else {
			workersOut = append(workersOut, map[string]any{
				"worker_id":         w,
				"storage_id":        nil,
				"boot_id":           nil,
				"last_heartbeat_at": nil,
				"state":             common.StateUnavailable,
			})
		}
	}

	return map[string]any{
		"workers":              workersOut,
		"replication_deficits": deficits,
		"repairs":              repairs,
		"recent_repairs":       recentRepairs,
	}, nil
}

// Read fetches and verifies a chunk from workerID, fencing against registry token changes.
func (r *Repairs) Read(ctx context.Context, chunk map[string]any, workerID string, requireHealthy bool) ([]byte, error) {
	token, err := r.registry.ReconciliationToken(workerID)
	if err != nil {
		return nil, err
	}
	isHealthy := false
	if requireHealthy {
		isHealthy, err = r.registry.IsEligible(workerID)
		if err != nil {
			return nil, err
		}
	}
	if token == nil || (requireHealthy && !isHealthy) {
		return nil, common.NewAPIError(503, "source_unavailable", "Repair source is unavailable")
	}

	genStr, _ := chunk["generation"].(string)
	cidStr, _ := chunk["chunk_id"].(string)
	sizeBytes, _ := chunk["size_bytes"].(int64)
	sha, _ := chunk["sha256"].(string)

	data, err := r.transfers.CheckedChunk(ctx, workerID, genStr, cidStr, sizeBytes, sha)
	if err != nil {
		return nil, err
	}
	tokenAfter, err := r.registry.ReconciliationToken(workerID)
	if err != nil {
		return nil, err
	}
	if tokenAfter == nil || *tokenAfter != *token {
		return nil, common.NewAPIError(503, "stale_operation", "Repair source changed during checked read")
	}
	return data, nil
}

// FindSource attempts checked reads across candidate workers and marks faults on APIError.
func (r *Repairs) FindSource(ctx context.Context, chunk map[string]any, candidates []string) (string, []byte, error) {
	cidStr, _ := chunk["chunk_id"].(string)
	cid, err := uuid.Parse(cidStr)
	if err != nil {
		return "", nil, err
	}
	for _, source := range candidates {
		data, err := r.Read(ctx, chunk, source, true)
		if err == nil {
			return source, data, nil
		}
		if _, isAPI := common.AsAPIError(err); isAPI {
			_ = r.store.PlacementFault(cid, source, "repair_read_failed")
			continue
		}
		return "", nil, err
	}
	return "", nil, common.NewAPIError(503, "no_valid_copy", "No valid copy is available for repair")
}

// RecoverWrite re-authorizes an uncommitted repair write surviving an uncertain reply or restart.
func (r *Repairs) RecoverWrite(ctx context.Context, chunk map[string]any, workerID string, token ReconciliationToken) error {
	cidStr, _ := chunk["chunk_id"].(string)
	oidStr, _ := chunk["object_id"].(string)
	cid, err := uuid.Parse(cidStr)
	if err != nil {
		return err
	}
	oid, err := uuid.Parse(oidStr)
	if err != nil {
		return err
	}

	source := workerID
	data, err := r.Read(ctx, chunk, workerID, false)
	if err != nil {
		if _, isAPI := common.AsAPIError(err); !isAPI {
			return err
		}
		eligibleList, err := r.registry.EligibleWorkerIDs()
		if err != nil {
			return err
		}
		eligible := make(map[string]bool, len(eligibleList))
		for _, w := range eligibleList {
			if w != workerID {
				eligible[w] = true
			}
		}
		activePlacements, err := r.store.ActiveChunkPlacements()
		if err != nil {
			return err
		}
		var candidates []string
		for _, p := range activePlacements {
			wid, _ := p["worker_id"].(string)
			if p["chunk_id"] == cidStr && eligible[wid] && p["reason"] == nil && p["retirement_id"] == nil {
				candidates = append(candidates, wid)
			}
		}
		source, data, err = r.FindSource(ctx, chunk, candidates)
		if err != nil {
			return err
		}
	}

	// Never publish solely from an inventory claim. A new receipt fences
	// both the previous controller epoch and a possibly superseded worker boot.
	op, err := r.store.CreatePutIntent(oid, cid, workerID, true, true)
	if err != nil {
		return err
	}
	if err := r.transfers.WriteChunk(ctx, op, data, &token, false); err != nil {
		return err
	}
	opID, _ := op["operation_id"].(string)
	opSeq, _ := op["operation_sequence"].(int64)
	repair, err := r.store.RecordRepair(cidStr, oidStr, &source, workerID, opID, opSeq, "recovered_repair_write")
	if err != nil {
		return err
	}
	_, _ = r.store.LogEvent(
		"controller.repair",
		"INFO",
		"CHUNK_REPAIRED",
		fmt.Sprintf(
			"CHUNK REPAIRED: chunk %s (object %s) on %s was repaired via write recovery from %s (op_seq=%d). Subsequent downloads can be built from this repaired chunk.",
			cidStr, oidStr, workerID, source, opSeq,
		),
		LogEventOptions{
			ObjectID:            oidStr,
			ChunkID:             cidStr,
			WorkerID:            workerID,
			SourceWorkerID:      source,
			DestinationWorkerID: workerID,
			Details:             repair,
		},
	)
	return nil
}

// Restore restores an under-replicated chunk onto an eligible destination worker.
func (r *Repairs) Restore(ctx context.Context, chunk map[string]any, placements, available []map[string]any, healthy map[string]map[string]any) error {
	cidStr, _ := chunk["chunk_id"].(string)
	oidStr, _ := chunk["object_id"].(string)
	sizeBytes, _ := chunk["size_bytes"].(int64)
	cid, err := uuid.Parse(cidStr)
	if err != nil {
		return err
	}
	oid, err := uuid.Parse(oidStr)
	if err != nil {
		return err
	}

	sources := make([]string, 0, len(available))
	sourceSet := make(map[string]bool, len(available))
	for _, p := range available {
		wid, _ := p["worker_id"].(string)
		sources = append(sources, wid)
		sourceSet[wid] = true
	}
	if len(sources) == 0 {
		return common.NewAPIError(503, "no_valid_copy", "No valid copy is available for repair")
	}

	var candidates []string
	for w, worker := range healthy {
		if sourceSet[w] {
			continue
		}
		var freeBytes int64
		if fb, ok := worker["free_bytes"].(int64); ok {
			freeBytes = fb
		}
		if freeBytes >= sizeBytes {
			candidates = append(candidates, w)
		}
	}
	if len(candidates) == 0 {
		return common.NewAPIError(503, "no_destination", "No distinct eligible worker has capacity")
	}

	existing := make(map[string]bool, len(placements))
	for _, p := range placements {
		if wid, ok := p["worker_id"].(string); ok {
			existing[wid] = true
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		inI := existing[candidates[i]]
		inJ := existing[candidates[j]]
		if inI != inJ {
			return inI
		}
		return candidates[i] < candidates[j]
	})
	destination := candidates[0]
	r.setRunningField("destination", destination)

	faultReason, hasFault, err := r.store.FaultReason(cid, destination)
	if err != nil {
		return err
	}
	reason := "missing_replica"
	if hasFault {
		reason = faultReason
	} else if !existing[destination] {
		reason = "worker_outage"
	}

	source, data, err := r.FindSource(ctx, chunk, sources)
	if err != nil {
		return err
	}
	r.setRunningField("source", source)

	_, _ = r.store.LogEvent(
		"controller.repair",
		"INFO",
		"REPAIR_STARTED",
		fmt.Sprintf("Starting repair of chunk %s (object %s): copying from %s -> %s (reason=%s)", cidStr, oidStr, source, destination, reason),
		LogEventOptions{
			ObjectID:            oidStr,
			ChunkID:             cidStr,
			WorkerID:            destination,
			SourceWorkerID:      source,
			DestinationWorkerID: destination,
			Details: map[string]any{
				"reason":   reason,
				"in_place": existing[destination],
			},
		},
	)

	token, err := r.registry.ReconciliationToken(destination)
	if err != nil {
		return err
	}
	op, err := r.store.CreatePutIntent(oid, cid, destination, true, false)
	if err != nil {
		return err
	}
	if err := r.transfers.WriteChunk(ctx, op, data, token, true); err != nil {
		return err
	}
	opID, _ := op["operation_id"].(string)
	opSeq, _ := op["operation_sequence"].(int64)
	repair, err := r.store.RecordRepair(cidStr, oidStr, &source, destination, opID, opSeq, reason)
	if err != nil {
		return err
	}
	_, _ = r.store.LogEvent(
		"controller.repair",
		"INFO",
		"CHUNK_REPAIRED",
		fmt.Sprintf(
			"CHUNK REPAIRED: chunk %s (object %s) on %s was repaired from %s (reason=%s, op_seq=%d). Subsequent downloads can be built from this repaired chunk.",
			cidStr, oidStr, destination, source, reason, opSeq,
		),
		LogEventOptions{
			ObjectID:            oidStr,
			ChunkID:             cidStr,
			WorkerID:            destination,
			SourceWorkerID:      source,
			DestinationWorkerID: destination,
			Details:             repair,
		},
	)
	remainingFaults, err := r.store.WorkerFaultCount(destination)
	if err != nil {
		return err
	}
	if remainingFaults == 0 {
		_, _ = r.store.LogEvent(
			"controller.repair",
			"INFO",
			"WORKER_REPAIRED",
			fmt.Sprintf(
				"WORKER REPAIRED: %s has been repaired and has no remaining faulty placements (latest repaired chunk=%s, source=%s, reason=%s)",
				destination, cidStr, source, reason,
			),
			LogEventOptions{
				ObjectID:            oidStr,
				ChunkID:             cidStr,
				WorkerID:            destination,
				SourceWorkerID:      source,
				DestinationWorkerID: destination,
				Details: map[string]any{
					"remaining_faults": int64(0),
					"reason":           reason,
					"in_place":         existing[destination],
				},
			},
		)
	}
	return nil
}

// Trim retires an excess replica after verifying two newer healthy copies.
func (r *Repairs) Trim(ctx context.Context, chunk map[string]any, placements, available []map[string]any, healthy map[string]map[string]any) error {
	cidStr, _ := chunk["chunk_id"].(string)
	oidStr, _ := chunk["object_id"].(string)
	cid, err := uuid.Parse(cidStr)
	if err != nil {
		return err
	}

	availSorted := make([]map[string]any, len(available))
	copy(availSorted, available)
	sort.Slice(availSorted, func(i, j int) bool {
		si, _ := availSorted[i]["operation_sequence"].(int64)
		sj, _ := availSorted[j]["operation_sequence"].(int64)
		return si > sj
	})
	keepCount := 2
	if len(availSorted) < keepCount {
		keepCount = len(availSorted)
	}
	keep := make([]string, 0, keepCount)
	keepSet := make(map[string]bool, keepCount)
	for i := 0; i < keepCount; i++ {
		wid, _ := availSorted[i]["worker_id"].(string)
		keep = append(keep, wid)
		keepSet[wid] = true
	}

	var excess []map[string]any
	for _, p := range placements {
		wid, _ := p["worker_id"].(string)
		if _, isHealthy := healthy[wid]; isHealthy && !keepSet[wid] {
			excess = append(excess, p)
		}
	}
	if len(excess) == 0 {
		return common.NewAPIError(503, "waiting_for_rejoin", "An excess placement is on an unavailable worker")
	}

	sort.Slice(excess, func(i, j int) bool {
		riNil := excess[i]["retirement_id"] == nil
		rjNil := excess[j]["retirement_id"] == nil
		if riNil != rjNil {
			return !riNil
		}
		si, _ := excess[i]["operation_sequence"].(int64)
		sj, _ := excess[j]["operation_sequence"].(int64)
		if si != sj {
			return si < sj
		}
		wi, _ := excess[i]["worker_id"].(string)
		wj, _ := excess[j]["worker_id"].(string)
		return wi < wj
	})
	target, _ := excess[0]["worker_id"].(string)
	r.setRunningField("destination", target)

	workersToToken := append(append([]string{}, keep...), target)
	tokens := make(map[string]*ReconciliationToken, len(workersToToken))
	for _, w := range workersToToken {
		tok, err := r.registry.ReconciliationToken(w)
		if err != nil {
			return err
		}
		tokens[w] = tok
	}

	for _, w := range keep {
		if _, err := r.Read(ctx, chunk, w, true); err != nil {
			if _, isAPI := common.AsAPIError(err); isAPI {
				_ = r.store.PlacementFault(cid, w, "retirement_read_failed")
			}
			return err
		}
	}

	for _, w := range workersToToken {
		tok := tokens[w]
		cur, err := r.registry.ReconciliationToken(w)
		if err != nil {
			return err
		}
		if tok == nil || cur == nil || *cur != *tok {
			return common.NewAPIError(503, "stale_operation", "A worker changed before excess-copy retirement")
		}
	}

	op, err := r.store.BeginRetirement(chunk, target)
	if err != nil {
		return err
	}
	mut, err := mutationHeadersFromOp(op)
	if err != nil {
		return err
	}
	opSeq := mut.OperationSeq
	headers := mut.ToHeaders()

	resp, err := r.transfers.Request(ctx, "DELETE", target, "/internal/chunks/"+cidStr, nil, headers, 64*1024)
	if err != nil {
		return err
	}
	targetCur, err := r.registry.ReconciliationToken(target)
	if err != nil {
		return err
	}
	if resp.StatusCode != 204 || targetCur == nil || *targetCur != *tokens[target] {
		return common.NewAPIError(503, "retirement_pending", "Excess worker did not confirm current retirement")
	}
	if err := r.store.FinishRetirement(op); err != nil {
		return err
	}

	_, _ = r.store.LogEvent(
		"controller.repair",
		"INFO",
		"REPLICA_RETIRED",
		fmt.Sprintf(
			"REPLICA RETIRED: excess copy of chunk %s (object %s) retired from %s; active copies kept on %s (op_seq=%d)",
			cidStr, oidStr, target, common.PyStrList(keep), opSeq,
		),
		LogEventOptions{
			ObjectID: oidStr,
			ChunkID:  cidStr,
			WorkerID: target,
			Details: map[string]any{
				"kept_workers":       keep,
				"operation_sequence": opSeq,
			},
		},
	)
	return nil
}

// RunOnce executes one due repair or retirement job in deterministic chunk-ID order.
func (r *Repairs) RunOnce(ctx context.Context) error {
	_, healthy, jobs, err := r.Snapshot()
	if err != nil {
		return err
	}

	cids := make([]string, 0, len(jobs))
	for cid := range jobs {
		cids = append(cids, cid)
	}
	sort.Strings(cids)

	now := r.Clock()
	r.mu.Lock()
	for cid := range r.failures {
		if _, ok := jobs[cid]; !ok {
			delete(r.failures, cid)
		}
	}
	var due []string
	for _, cid := range cids {
		if fail, ok := r.failures[cid]; !ok || fail.retryAt <= now {
			due = append(due, cid)
		}
	}
	if len(due) == 0 {
		r.mu.Unlock()
		return nil
	}
	chosen := due[0]
	for _, key := range due {
		if key > r.cursor {
			chosen = key
			break
		}
	}
	r.cursor = chosen
	r.running = map[string]any{
		"chunk_id":     chosen,
		"state":        "running",
		"source":       nil,
		"destination":  nil,
		"error_reason": nil,
	}
	r.mu.Unlock()

	defer func() {
		r.mu.Lock()
		r.running = nil
		r.mu.Unlock()
	}()

	job := jobs[chosen]
	if len(job.available) < 2 {
		err = r.Restore(ctx, job.chunk, job.placements, job.available, healthy)
	} else {
		err = r.Trim(ctx, job.chunk, job.placements, job.available, healthy)
	}

	if err == nil {
		r.mu.Lock()
		delete(r.failures, chosen)
		r.mu.Unlock()
		return nil
	}

	if apiErr, ok := common.AsAPIError(err); ok {
		r.mu.Lock()
		prevAttempts := 0
		if prev, exists := r.failures[chosen]; exists {
			prevAttempts = prev.attempts
		}
		attempts := prevAttempts + 1
		shift := attempts - 1
		if shift > 3 {
			shift = 3
		}
		delay := float64(int64(1) << shift)
		statusCopy := cloneMap(r.running)
		statusCopy["state"] = "blocked"
		statusCopy["error_reason"] = apiErr.Code
		r.failures[chosen] = repairFailure{
			attempts: attempts,
			retryAt:  r.Clock() + delay,
			status:   statusCopy,
		}
		destStr, _ := statusCopy["destination"].(string)
		srcStr, _ := statusCopy["source"].(string)
		r.mu.Unlock()

		oidStr, _ := job.chunk["object_id"].(string)
		_, _ = r.store.LogEvent(
			"controller.repair",
			"WARNING",
			"REPAIR_BLOCKED",
			fmt.Sprintf(
				"Repair of chunk %s (object %s) blocked: %s (attempt=%d, retry_in=%.0fs)",
				chosen, oidStr, apiErr.Code, attempts, delay,
			),
			LogEventOptions{
				ObjectID:            oidStr,
				ChunkID:             chosen,
				WorkerID:            destStr,
				SourceWorkerID:      srcStr,
				DestinationWorkerID: destStr,
				Details: map[string]any{
					"error_code":          apiErr.Code,
					"attempt":             attempts,
					"retry_delay_seconds": int64(delay),
				},
			},
		)
		return nil
	}
	return err
}
