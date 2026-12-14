package controller_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func httpJSON(t *testing.T, ts *httptest.Server, method, path string, body any, headers ...map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	hasCT := false
	for _, h := range headers {
		for k := range h {
			if strings.EqualFold(k, "Content-Type") {
				hasCT = true
			}
		}
	}
	if body != nil {
		switch v := body.(type) {
		case []byte:
			reader = bytes.NewReader(v)
		case string:
			reader = strings.NewReader(v)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			reader = bytes.NewReader(b)
			if !hasCT {
				headers = append(headers, map[string]string{"Content-Type": "application/json"})
			}
		}
	}
	req, err := http.NewRequest(method, ts.URL+path, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for _, h := range headers {
		for k, v := range h {
			req.Header.Set(k, v)
		}
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return resp, data
}

func decodeMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decodeMap(%q): %v", string(data), err)
	}
	return m
}

func TestLifecycleClosesResourcesAndEpochSurvivesRestart(t *testing.T) {
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")
	app := controller.NewApp(cfg)

	if _, err := os.Stat(cfg.DatabasePath); !os.IsNotExist(err) {
		t.Fatalf("NewApp should not create database before Start")
	}

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	store := app.Store()
	httpClient := app.HTTPClient()
	epoch := store.Epoch()
	if httpClient.Timeout != 5*time.Second {
		t.Fatalf("timeout=%v, want 5s", httpClient.Timeout)
	}

	ts := httptest.NewServer(app.Handler())
	resp, body := httpJSON(t, ts, "GET", "/health/live", nil)
	if resp.StatusCode != 200 || decodeMap(t, body)["status"] != "live" {
		t.Fatalf("/health/live status=%d body=%s", resp.StatusCode, body)
	}
	if app.ClientClosed() {
		t.Fatalf("client should not be closed")
	}
	resp, body = httpJSON(t, ts, "GET", "/health/ready", nil)
	if resp.StatusCode != 503 || decodeMap(t, body)["error"].(map[string]any)["code"] != "storage_unavailable" {
		t.Fatalf("/health/ready status=%d body=%s", resp.StatusCode, body)
	}
	ts.Close()
	if err := app.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !store.Closed() || !app.ClientClosed() {
		t.Fatalf("expected store and client closed")
	}

	app2 := controller.NewApp(cfg)
	if err := app2.Start(context.Background()); err != nil {
		t.Fatalf("Start 2: %v", err)
	}
	defer app2.Close()
	if app2.Store().Epoch() != epoch+1 {
		t.Fatalf("epoch=%d, want %d", app2.Store().Epoch(), epoch+1)
	}
}

func TestSharedHTTPClientUsesInjectedTransportAndDoesNotFollowRedirects(t *testing.T) {
	var requested []string
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requested = append(requested, req.URL.String())
		return &http.Response{
			StatusCode: 302,
			Header:     http.Header{"Location": []string{"http://untrusted/"}},
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	})
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")
	app := controller.NewApp(cfg, controller.WithTransport(rt))
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer app.Close()

	resp, err := app.HTTPClient().Get("http://worker1:8000/chunks")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 302 {
		t.Fatalf("status=%d, want 302", resp.StatusCode)
	}
	if len(requested) != 1 || requested[0] != "http://worker1:8000/chunks" {
		t.Fatalf("requested=%v", requested)
	}
}

func TestRegistryHTTPContractAndNoPrematureReadiness(t *testing.T) {
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")
	app := controller.NewApp(cfg)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer app.Close()

	ts := httptest.NewServer(app.Handler())
	defer ts.Close()

	for _, id := range makeIdentities() {
		hb := makeHeartbeat(id)
		hb.FreeBytes = 100
		resp, _ := httpJSON(t, ts, "POST", "/internal/workers/heartbeat", hb)
		if resp.StatusCode != 409 {
			t.Fatalf("heartbeat before register status=%d, want 409", resp.StatusCode)
		}
		resp, body := httpJSON(t, ts, "POST", "/internal/workers/register", id)
		if resp.StatusCode != 200 {
			t.Fatalf("register status=%d body=%s", resp.StatusCode, body)
		}
		var regResp common.RegistrationResponse
		if err := json.Unmarshal(body, &regResp); err != nil {
			t.Fatalf("decode regResp: %v", err)
		}
		if regResp.ControllerEpoch != app.Store().Epoch() || regResp.HeartbeatIntervalSeconds != 1.0 || regResp.State != common.StateReconciling {
			t.Fatalf("regResp=%+v", regResp)
		}
		resp, body = httpJSON(t, ts, "POST", "/internal/workers/heartbeat", hb)
		if resp.StatusCode != 200 {
			t.Fatalf("heartbeat status=%d body=%s", resp.StatusCode, body)
		}
		var hbResp common.HeartbeatResponse
		if err := json.Unmarshal(body, &hbResp); err != nil {
			t.Fatalf("decode hbResp: %v", err)
		}
		if len(hbResp.AcknowledgedReportIDs) != 0 {
			t.Fatalf("acked=%v, want empty", hbResp.AcknowledgedReportIDs)
		}
	}
	resp, _ := httpJSON(t, ts, "GET", "/health/ready", nil)
	if resp.StatusCode != 503 {
		t.Fatalf("/health/ready status=%d, want 503", resp.StatusCode)
	}
}

func TestInvalidRegistrationIs400WithEnvelope(t *testing.T) {
	bodies := []map[string]any{
		{},
		{"worker_id": "worker5", "storage_id": uuid.NewString(), "boot_id": uuid.NewString()},
		{"worker_id": "worker1", "storage_id": "../file", "boot_id": uuid.NewString()},
		{"worker_id": "worker1", "storage_id": uuid.NewString(), "boot_id": uuid.NewString(), "url": "http://arbitrary"},
	}
	for _, body := range bodies {
		cfg := common.DefaultControllerConfig()
		cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")
		app := controller.NewApp(cfg)
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		ts := httptest.NewServer(app.Handler())
		resp, raw := httpJSON(t, ts, "POST", "/internal/workers/register", body)
		ts.Close()
		_ = app.Close()

		if resp.StatusCode != 400 {
			t.Fatalf("status=%d body=%s, want 400", resp.StatusCode, raw)
		}
		var env common.ErrorEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("unmarshal envelope: %v", err)
		}
		if env.Error.Code != "invalid_request" || env.Error.RequestID.String() != resp.Header.Get("X-Request-ID") {
			t.Fatalf("envelope=%+v hdr=%s", env, resp.Header.Get("X-Request-ID"))
		}
	}
}

func TestErrorsRequestIDsAndValidationDoNotExposeInputs(t *testing.T) {
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")
	app := controller.NewApp(cfg)
	app.Router().Handle("GET", "/probe/{object_id}", func(w http.ResponseWriter, r *http.Request, p common.Params) {
		if _, err := common.ParseUUIDParam(p["object_id"]); err != nil {
			common.WriteAPIError(w, r, err)
			return
		}
		common.WriteAPIError(w, r, common.NewAPIError(409, "example_conflict", "An explicit conflict"))
	})
	app.Router().Handle("GET", "/unexpected", func(w http.ResponseWriter, r *http.Request, _ common.Params) {
		panic("private database path /secret/location")
	})

	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer app.Close()

	ts := httptest.NewServer(app.Handler())
	defer ts.Close()

	reqID := uuid.NewString()
	resp, body := httpJSON(t, ts, "GET", "/probe/"+uuid.NewString(), nil, map[string]string{"X-Request-ID": reqID})
	if resp.StatusCode != 409 {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	var env common.ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Error.Code != "example_conflict" || env.Error.Message != "An explicit conflict" || env.Error.RequestID.String() != reqID {
		t.Fatalf("env=%+v", env)
	}

	resp, body = httpJSON(t, ts, "GET", "/probe/private-input", nil, map[string]string{"X-Request-ID": "bad"})
	if resp.StatusCode != 400 || strings.Contains(string(body), "private-input") {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if _, err := uuid.Parse(resp.Header.Get("X-Request-ID")); err != nil {
		t.Fatalf("invalid X-Request-ID %q: %v", resp.Header.Get("X-Request-ID"), err)
	}

	resp, _ = httpJSON(t, ts, "POST", "/internal/workers/register", "{broken", map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != 400 {
		t.Fatalf("malformed status=%d, want 400", resp.StatusCode)
	}

	resp, body = httpJSON(t, ts, "GET", "/missing", nil)
	if resp.StatusCode != 404 || decodeMap(t, body)["error"].(map[string]any)["code"] != "not_found" {
		t.Fatalf("missing status=%d body=%s", resp.StatusCode, body)
	}

	resp, body = httpJSON(t, ts, "GET", "/unexpected", nil)
	if resp.StatusCode != 500 || strings.Contains(string(body), "private") || decodeMap(t, body)["error"].(map[string]any)["code"] != "internal_error" {
		t.Fatalf("unexpected status=%d body=%s", resp.StatusCode, body)
	}
}

func TestFailedClientStartupClosesDatabase(t *testing.T) {
	var stores []*controller.MetadataStore
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "metadata.sqlite3")

	app := controller.NewApp(
		cfg,
		controller.WithStoreFactory(func(path string) (*controller.MetadataStore, error) {
			s, err := controller.NewMetadataStore(path)
			if err == nil {
				stores = append(stores, s)
			}
			return s, err
		}),
		controller.WithHTTPClientFactory(func(common.ControllerConfig, http.RoundTripper) (*http.Client, error) {
			return nil, errors.New("client initialization failure")
		}),
	)

	err := app.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "initialization failure") {
		t.Fatalf("got err=%v, want initialization failure", err)
	}
	if len(stores) != 1 || !stores[0].Closed() {
		t.Fatalf("expected 1 closed store, got %d", len(stores))
	}
}
