package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"course-distributed-object-store/internal/common"
)

// ReconciliationToken binds a reconciliation pass to a specific worker boot and registry revision.
type ReconciliationToken struct {
	StorageID string
	BootID    string
	Revision  int64
}

type stateTransition struct {
	WorkerID string
	Prev     *common.WorkerState
	Next     common.WorkerState
}

var monotonicEpoch = time.Now()

func defaultMonotonicClock() float64 {
	return time.Since(monotonicEpoch).Seconds()
}

// WorkerRegistry tracks worker liveness, reconciliation tokens, and state transitions.
type WorkerRegistry struct {
	store         *MetadataStore
	config        common.ControllerConfig
	Clock         func() float64
	mu            sync.Mutex
	lastSeen      map[string]float64
	reconciled    map[string]ReconciliationToken
	revision      map[string]int64
	reportsMore   map[string]bool
	observedState map[string]common.WorkerState
}

// NewWorkerRegistry creates a WorkerRegistry backed by store and config.
func NewWorkerRegistry(store *MetadataStore, config common.ControllerConfig, clock ...func() float64) *WorkerRegistry {
	clk := defaultMonotonicClock
	if len(clock) > 0 && clock[0] != nil {
		clk = clock[0]
	}
	return &WorkerRegistry{
		store:         store,
		config:        config,
		Clock:         clk,
		lastSeen:      map[string]float64{},
		reconciled:    map[string]ReconciliationToken{},
		revision:      map[string]int64{},
		reportsMore:   map[string]bool{},
		observedState: map[string]common.WorkerState{},
	}
}

// Register binds a worker boot and resets its state to RECONCILING.
func (r *WorkerRegistry) Register(identity common.WorkerRegistration) (common.RegistrationResponse, error) {
	r.mu.Lock()
	if err := r.store.Register(identity); err != nil {
		r.mu.Unlock()
		return common.RegistrationResponse{}, err
	}
	r.invalidateLocked(identity.WorkerID)
	r.lastSeen[identity.WorkerID] = r.Clock()
	r.mu.Unlock()
	return common.RegistrationResponse{
		ControllerEpoch:          r.store.Epoch(),
		HeartbeatIntervalSeconds: r.config.HeartbeatIntervalSeconds,
		State:                    common.StateReconciling,
	}, nil
}

// Heartbeat validates registration, stores integrity reports, and returns the worker's current state.
func (r *WorkerRegistry) Heartbeat(heartbeat common.WorkerHeartbeat) (common.HeartbeatResponse, error) {
	r.mu.Lock()
	last, ok := r.lastSeen[heartbeat.WorkerID]
	if !ok {
		r.mu.Unlock()
		return common.HeartbeatResponse{}, common.NewAPIError(409, "registration_required", "Register with this controller process first")
	}
	// Expiry cannot be erased by a late heartbeat without reconciliation.
	if r.Clock()-last >= r.config.SuspectAfterSeconds {
		r.invalidateLocked(heartbeat.WorkerID)
	}
	acknowledged, err := r.store.AcceptHeartbeat(heartbeat)
	if err != nil {
		r.mu.Unlock()
		return common.HeartbeatResponse{}, err
	}
	if len(heartbeat.IntegrityReports) > 0 || heartbeat.IntegrityReportsMore {
		r.invalidateLocked(heartbeat.WorkerID)
	}
	if heartbeat.IntegrityReportsMore {
		r.reportsMore[heartbeat.WorkerID] = true
	} else {
		delete(r.reportsMore, heartbeat.WorkerID)
	}
	r.lastSeen[heartbeat.WorkerID] = r.Clock()
	workers, transitions, err := r.snapshotLocked()
	if err != nil {
		r.mu.Unlock()
		return common.HeartbeatResponse{}, err
	}
	st, err := r.stateLocked(workers, heartbeat.WorkerID)
	r.mu.Unlock()

	r.logTransitions(transitions)
	if err != nil {
		return common.HeartbeatResponse{}, err
	}
	return common.HeartbeatResponse{
		ControllerEpoch:       r.store.Epoch(),
		State:                 st,
		AcknowledgedReportIDs: acknowledged,
	}, nil
}

// Snapshot evaluates current worker states and logs any state transitions outside the lock.
func (r *WorkerRegistry) Snapshot() ([]map[string]any, error) {
	r.mu.Lock()
	workers, transitions, err := r.snapshotLocked()
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	r.logTransitions(transitions)
	return workers, nil
}

func (r *WorkerRegistry) snapshotLocked() ([]map[string]any, []stateTransition, error) {
	now := r.Clock()
	workers, err := r.store.Workers()
	if err != nil {
		return nil, nil, err
	}
	var transitions []stateTransition
	for _, worker := range workers {
		wid, _ := worker["worker_id"].(string)
		storageID, _ := worker["storage_id"].(string)
		bootID, _ := worker["boot_id"].(string)

		state := common.StateReconciling
		key := ReconciliationToken{
			StorageID: storageID,
			BootID:    bootID,
			Revision:  r.revision[wid],
		}
		if rec, ok := r.reconciled[wid]; ok && rec == key {
			state = common.StateHealthy
		}
		if seen, hasSeen := r.lastSeen[wid]; hasSeen {
			age := math.Max(0.0, now-seen)
			if age >= r.config.UnavailableAfterSeconds {
				state = common.StateUnavailable
				r.invalidateLocked(wid)
			} else if age >= r.config.SuspectAfterSeconds {
				state = common.StateSuspect
				r.invalidateLocked(wid)
			}
		}
		worker["state"] = state
		prev, hasPrev := r.observedState[wid]
		if !hasPrev || prev != state {
			var prevPtr *common.WorkerState
			if hasPrev {
				p := prev
				prevPtr = &p
			}
			r.observedState[wid] = state
			transitions = append(transitions, stateTransition{
				WorkerID: wid,
				Prev:     prevPtr,
				Next:     state,
			})
		}
	}
	return workers, transitions, nil
}

func (r *WorkerRegistry) logTransitions(transitions []stateTransition) {
	for _, t := range transitions {
		level := "INFO"
		if t.Next == common.StateSuspect || t.Next == common.StateUnavailable {
			level = "WARNING"
		}
		oldLabel := "UNKNOWN"
		if t.Prev != nil {
			oldLabel = string(*t.Prev)
		}
		_, _ = r.store.LogEvent(
			"controller.registry",
			level,
			"WORKER_STATE_CHANGED",
			fmt.Sprintf("Worker %s state changed: %s -> %s", t.WorkerID, oldLabel, string(t.Next)),
			LogEventOptions{
				WorkerID: t.WorkerID,
				Details: map[string]any{
					"previous_state": oldLabel,
					"new_state":      string(t.Next),
				},
			},
		)
	}
}

func (r *WorkerRegistry) stateLocked(workers []map[string]any, workerID string) (common.WorkerState, error) {
	for _, w := range workers {
		if w["worker_id"] == workerID {
			if st, ok := w["state"].(common.WorkerState); ok {
				return st, nil
			}
		}
	}
	return "", fmt.Errorf("worker %q not found", workerID)
}

// EligibleWorkerIDs returns the IDs of all currently HEALTHY workers.
func (r *WorkerRegistry) EligibleWorkerIDs() ([]string, error) {
	workers, err := r.Snapshot()
	if err != nil {
		return nil, err
	}
	eligible := []string{}
	for _, w := range workers {
		if st, ok := w["state"].(common.WorkerState); ok && st == common.StateHealthy {
			if wid, ok := w["worker_id"].(string); ok {
				eligible = append(eligible, wid)
			}
		}
	}
	return eligible, nil
}

// IsEligible reports whether workerID is currently HEALTHY.
func (r *WorkerRegistry) IsEligible(workerID string) (bool, error) {
	st, err := r.State(workerID)
	if err != nil {
		return false, err
	}
	return st == common.StateHealthy, nil
}

// State returns the current WorkerState for workerID.
func (r *WorkerRegistry) State(workerID string) (common.WorkerState, error) {
	workers, err := r.Snapshot()
	if err != nil {
		return "", err
	}
	return r.stateLocked(workers, workerID)
}

// Invalidate drops reconciliation eligibility for workerID and increments its revision.
func (r *WorkerRegistry) Invalidate(workerID string) {
	r.mu.Lock()
	r.invalidateLocked(workerID)
	r.mu.Unlock()
}

func (r *WorkerRegistry) invalidateLocked(workerID string) {
	delete(r.reconciled, workerID)
	r.revision[workerID]++
}

func (r *WorkerRegistry) reconciliationTokenLocked(workers []map[string]any, workerID string) *ReconciliationToken {
	var found map[string]any
	for _, w := range workers {
		if w["worker_id"] == workerID {
			found = w
			break
		}
	}
	if found == nil {
		return nil
	}
	if _, hasSeen := r.lastSeen[workerID]; !hasSeen {
		return nil
	}
	st, _ := found["state"].(common.WorkerState)
	if st == common.StateSuspect || st == common.StateUnavailable {
		return nil
	}
	if r.reportsMore[workerID] {
		return nil
	}
	storageID, _ := found["storage_id"].(string)
	bootID, _ := found["boot_id"].(string)
	tok := ReconciliationToken{
		StorageID: storageID,
		BootID:    bootID,
		Revision:  r.revision[workerID],
	}
	return &tok
}

// ReconciliationToken returns a current token if workerID is eligible to reconcile, or nil.
func (r *WorkerRegistry) ReconciliationToken(workerID string) (*ReconciliationToken, error) {
	r.mu.Lock()
	workers, transitions, err := r.snapshotLocked()
	var tok *ReconciliationToken
	if err == nil {
		tok = r.reconciliationTokenLocked(workers, workerID)
	}
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	r.logTransitions(transitions)
	return tok, nil
}

// MarkReconciled marks workerID HEALTHY if its current reconciliation token still matches token.
func (r *WorkerRegistry) MarkReconciled(workerID string, token ReconciliationToken) (bool, error) {
	r.mu.Lock()
	workers, transitions, err := r.snapshotLocked()
	ok := false
	if err == nil {
		cur := r.reconciliationTokenLocked(workers, workerID)
		if cur != nil && *cur == token {
			r.reconciled[workerID] = token
			ok = true
		}
	}
	r.mu.Unlock()
	if err != nil {
		return false, err
	}
	r.logTransitions(transitions)
	return ok, nil
}

// ConsumeCapacity reduces cached free_bytes for workerID after a durable chunk write.
func (r *WorkerRegistry) ConsumeCapacity(workerID string, length int64) error {
	if length < 0 {
		return errors.New("length must be non-negative")
	}
	return r.store.WithTx(func(conn *sql.Conn) error {
		_, err := conn.ExecContext(
			context.Background(),
			"UPDATE workers SET free_bytes=MAX(0,free_bytes-?) WHERE worker_id=?",
			length, workerID,
		)
		return err
	})
}
