package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

const (
	defaultRequestTimeout    = 2 * time.Second
	defaultInitialRetryDelay = 250 * time.Millisecond
	defaultMaxRetryDelay     = 4 * time.Second
)

// Membership manages worker registration and periodic heartbeats with the controller.
type Membership struct {
	store   *ChunkStore
	client  *http.Client
	baseURL string
	ready   atomic.Bool

	InitialRetryDelay time.Duration
	MaxRetryDelay     time.Duration
	RequestTimeout    time.Duration
}

// NewMembership constructs a Membership lifecycle manager for store using client and controller baseURL.
func NewMembership(store *ChunkStore, client *http.Client, baseURL string) *Membership {
	if client == nil {
		client = &http.Client{CheckRedirect: common.NoRedirect}
	}
	return &Membership{
		store:             store,
		client:            client,
		baseURL:           strings.TrimRight(baseURL, "/"),
		InitialRetryDelay: defaultInitialRetryDelay,
		MaxRetryDelay:     defaultMaxRetryDelay,
		RequestTimeout:    defaultRequestTimeout,
	}
}

// Ready reports whether the controller most recently confirmed this worker is HEALTHY.
func (m *Membership) Ready() bool {
	return m.ready.Load()
}

func (m *Membership) register(ctx context.Context) (*common.RegistrationResponse, error) {
	id := m.store.Identity()
	payload, err := json.Marshal(id)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, m.RequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(
		reqCtx, http.MethodPost, m.baseURL+"/internal/workers/register", bytes.NewReader(payload),
	)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := common.ReadBounded(resp.Body, 4<<20)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("register failed with status %d", resp.StatusCode)
	}
	var reg common.RegistrationResponse
	if err := common.DecodeModel(body, &reg); err != nil {
		return nil, err
	}
	if err := m.store.ObserveControllerEpoch(reg.ControllerEpoch); err != nil {
		return nil, err
	}
	m.store.LogEvent(
		"worker.membership",
		"INFO",
		"WORKER_REGISTERED_WITH_CONTROLLER",
		fmt.Sprintf("Worker %s registered with controller (epoch=%d)", id.WorkerID, reg.ControllerEpoch),
		WithDetails(map[string]any{"controller_epoch": reg.ControllerEpoch}),
	)
	return &reg, nil
}

func (m *Membership) heartbeat(ctx context.Context) (*common.HeartbeatResponse, bool, error) {
	freeBytes, err := m.store.FreeBytes()
	if err != nil {
		return nil, false, err
	}
	reports, more, err := m.store.IntegrityBatch()
	if err != nil {
		return nil, false, err
	}
	id := m.store.Identity()
	if len(reports) > 0 {
		chunkIDs := make([]string, len(reports))
		reportDetails := make([]map[string]any, len(reports))
		for i, r := range reports {
			chunkIDs[i] = r.ChunkID.String()
			reportDetails[i] = map[string]any{
				"report_id": r.ReportID.String(),
				"chunk_id":  r.ChunkID.String(),
				"outcome":   r.Outcome,
			}
		}
		m.store.LogEvent(
			"worker.membership",
			"WARNING",
			"INTEGRITY_REPORT_SENT",
			fmt.Sprintf(
				"Worker %s sending %d integrity report(s) to controller: %s",
				id.WorkerID, len(reports), common.PyStrList(chunkIDs),
			),
			WithChunkID(reports[0].ChunkID),
			WithObjectID(reports[0].ObjectID),
			WithDetails(map[string]any{"reports": reportDetails}),
		)
	}

	msg := common.WorkerHeartbeat{
		WorkerID:             id.WorkerID,
		StorageID:            id.StorageID,
		BootID:               id.BootID,
		FreeBytes:            freeBytes,
		IntegrityReports:     reports,
		IntegrityReportsMore: more,
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return nil, false, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, m.RequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(
		reqCtx, http.MethodPost, m.baseURL+"/internal/workers/heartbeat", bytes.NewReader(payload),
	)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	body, err := common.ReadBounded(resp.Body, 4<<20)
	if err != nil {
		return nil, false, err
	}
	if resp.StatusCode == http.StatusConflict {
		var env common.ErrorEnvelope
		if err := common.DecodeModel(body, &env); err != nil {
			return nil, false, err
		}
		if env.Error.Code == "registration_required" {
			return nil, true, nil
		}
		return nil, false, common.NewAPIError(resp.StatusCode, env.Error.Code, env.Error.Message)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, false, fmt.Errorf("heartbeat failed with status %d", resp.StatusCode)
	}
	var hb common.HeartbeatResponse
	if err := common.DecodeModel(body, &hb); err != nil {
		return nil, false, err
	}
	if err := m.store.ObserveControllerEpoch(hb.ControllerEpoch); err != nil {
		return nil, false, err
	}

	sent := make(map[uuid.UUID]struct{}, len(reports))
	for _, r := range reports {
		sent[r.ReportID] = struct{}{}
	}
	acked := make([]uuid.UUID, 0, len(hb.AcknowledgedReportIDs))
	for _, rid := range hb.AcknowledgedReportIDs {
		if _, ok := sent[rid]; ok {
			acked = append(acked, rid)
		}
	}
	if err := m.store.AcknowledgeReports(acked); err != nil {
		return nil, false, err
	}
	return &hb, false, nil
}

// Run loops registering and heartbeating with exponential backoff until ctx is canceled.
func (m *Membership) Run(ctx context.Context) {
	var registration *common.RegistrationResponse
	retryDelay := m.InitialRetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultInitialRetryDelay
	}
	maxDelay := m.MaxRetryDelay
	if maxDelay <= 0 {
		maxDelay = defaultMaxRetryDelay
	}
	initialDelay := retryDelay

	sleep := func(d time.Duration) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		var err error
		if registration == nil {
			registration, err = m.register(ctx)
		}
		var hb *common.HeartbeatResponse
		var regRequired bool
		if err == nil {
			hb, regRequired, err = m.heartbeat(ctx)
		}
		if err == nil {
			if regRequired || hb.ControllerEpoch != registration.ControllerEpoch {
				registration = nil
			} else {
				wasReady := m.ready.Load()
				nowReady := hb.State == common.StateHealthy
				m.ready.Store(nowReady)
				if nowReady != wasReady {
					level := "WARNING"
					if nowReady {
						level = "INFO"
					}
					m.store.LogEvent(
						"worker.membership",
						level,
						"WORKER_READY_CHANGED",
						fmt.Sprintf(
							"Worker %s readiness changed: %s -> %s (state=%s)",
							m.store.Identity().WorkerID,
							common.PyBool(wasReady),
							common.PyBool(nowReady),
							string(hb.State),
						),
						WithDetails(map[string]any{
							"ready": nowReady,
							"state": string(hb.State),
						}),
					)
				}
				retryDelay = initialDelay
				interval := time.Duration(registration.HeartbeatIntervalSeconds * float64(time.Second))
				if interval <= 0 {
					interval = time.Millisecond
				}
				if !sleep(interval) {
					return
				}
				continue
			}
		} else {
			if ctx.Err() != nil {
				return
			}
			if retryDelay == initialDelay {
				log.Printf("Worker could not confirm controller membership (%v)", err)
			}
		}
		m.ready.Store(false)
		if !sleep(retryDelay) {
			return
		}
		retryDelay *= 2
		if retryDelay > maxDelay {
			retryDelay = maxDelay
		}
	}
}
