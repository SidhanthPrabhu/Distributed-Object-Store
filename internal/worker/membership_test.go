package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func waitUntil(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("Worker membership did not reach the expected state")
}

func jsonResponse(status int, v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func TestMembershipRetriesAndReconcilesAgainAfterControllerRestart(t *testing.T) {
	cfg := DefaultWorkerConfig("worker2", t.TempDir())
	cfg.ControllerURL = "http://controller:8000"

	type regEntry struct {
		epoch int64
		reg   common.WorkerRegistration
	}
	var mu sync.Mutex
	reachable := false
	epoch := int64(1)
	state := common.StateReconciling
	var registrations []regEntry
	var heartbeats []int64
	var attempts []string

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		bodyBytes, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		defer mu.Unlock()

		attempts = append(attempts, req.URL.Path)
		if !reachable {
			return nil, errors.New("controller offline")
		}
		switch req.URL.Path {
		case "/internal/workers/register":
			var reg common.WorkerRegistration
			if err := common.DecodeModel(bodyBytes, &reg); err != nil {
				t.Fatalf("invalid registration payload: %v", err)
			}
			registrations = append(registrations, regEntry{epoch: epoch, reg: reg})
			return jsonResponse(http.StatusOK, map[string]any{
				"controller_epoch":           epoch,
				"heartbeat_interval_seconds": 0.02,
				"state":                      "RECONCILING",
			}), nil
		case "/internal/workers/heartbeat":
			var hb common.WorkerHeartbeat
			if err := common.DecodeModel(bodyBytes, &hb); err != nil {
				t.Fatalf("invalid heartbeat payload: %v", err)
			}
			lastReg := registrations[len(registrations)-1]
			if lastReg.epoch != epoch {
				return jsonResponse(http.StatusConflict, common.ErrorEnvelope{
					Error: common.ErrorDetail{
						Code:      "registration_required",
						Message:   "Register this worker boot first",
						RequestID: hb.BootID,
					},
				}), nil
			}
			if hb.Identity() != lastReg.reg {
				t.Fatalf("heartbeat identity %+v != registration %+v", hb.Identity(), lastReg.reg)
			}
			if hb.FreeBytes < 0 {
				t.Fatalf("negative free bytes: %d", hb.FreeBytes)
			}
			if len(hb.IntegrityReports) != 0 || hb.IntegrityReportsMore {
				t.Fatalf("unexpected integrity reports: %+v", hb)
			}
			heartbeats = append(heartbeats, epoch)
			return jsonResponse(http.StatusOK, map[string]any{
				"controller_epoch":        epoch,
				"state":                   string(state),
				"acknowledged_report_ids": []uuid.UUID{},
			}), nil
		default:
			t.Fatalf("unexpected path: %s", req.URL.Path)
			return nil, nil
		}
	})

	app, err := NewApp(
		cfg,
		WithHTTPTransport(transport),
		WithInitialRetryDelay(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.Start(ctx)
	defer app.Close()

	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	client := srv.Client()

	hasAttemptCount := func(n int) bool {
		mu.Lock()
		defer mu.Unlock()
		return len(attempts) >= n
	}
	hasHeartbeatEpoch := func(target int64) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range heartbeats {
			if e == target {
				return true
			}
		}
		return false
	}
	readyStatus := func() int {
		resp, err := client.Get(srv.URL + "/health/ready")
		if err != nil {
			t.Fatalf("GET /health/ready: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	waitUntil(t, func() bool { return hasAttemptCount(2) })
	resp, err := client.Get(srv.URL + "/health/live")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 live, err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()
	if s := readyStatus(); s != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 ready, got %d", s)
	}

	mu.Lock()
	reachable = true
	mu.Unlock()
	waitUntil(t, func() bool { return hasHeartbeatEpoch(1) })
	if s := readyStatus(); s != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while RECONCILING, got %d", s)
	}

	mu.Lock()
	state = common.StateHealthy
	mu.Unlock()
	waitUntil(t, func() bool { return readyStatus() == http.StatusOK })

	mu.Lock()
	reachable = false
	mu.Unlock()
	waitUntil(t, func() bool { return readyStatus() == http.StatusServiceUnavailable })

	mu.Lock()
	epoch = 2
	state = common.StateReconciling
	reachable = true
	mu.Unlock()
	waitUntil(t, func() bool { return hasHeartbeatEpoch(2) })
	if s := readyStatus(); s != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while RECONCILING in epoch 2, got %d", s)
	}

	mu.Lock()
	if len(registrations) != 2 || registrations[0].epoch != 1 || registrations[1].epoch != 2 {
		t.Fatalf("unexpected registrations: %+v", registrations)
	}
	if registrations[0].reg != registrations[1].reg {
		t.Fatalf("registration identity changed across controller restart: %+v vs %+v", registrations[0].reg, registrations[1].reg)
	}
	state = common.StateHealthy
	mu.Unlock()

	waitUntil(t, func() bool { return readyStatus() == http.StatusOK })
}
