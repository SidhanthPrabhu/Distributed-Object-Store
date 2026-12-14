package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/client"
	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
	"course-distributed-object-store/internal/worker"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResp(status int, body any, headers map[string]string) *http.Response {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	h := make(http.Header)
	if body != nil {
		h.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     h,
		Body:       io.NopCloser(bytes.NewReader(raw)),
	}
}

type simChunk struct {
	fields map[string]any
	data   []byte
}

type workerDouble struct {
	mu         sync.Mutex
	identities map[string]common.WorkerRegistration
	chunks     map[string]map[string]simChunk
	offline    map[string]bool
	getModes   map[string]string // "worker|cid" -> mode
}

func newWorkerDouble() *workerDouble {
	wd := &workerDouble{
		identities: make(map[string]common.WorkerRegistration, 4),
		chunks:     make(map[string]map[string]simChunk, 4),
		offline:    make(map[string]bool),
		getModes:   make(map[string]string),
	}
	for _, w := range common.WorkerIDs {
		wd.identities[w] = common.WorkerRegistration{
			WorkerID:  w,
			StorageID: uuid.New(),
			BootID:    uuid.New(),
		}
		wd.chunks[w] = make(map[string]simChunk)
	}
	return wd
}

func (wd *workerDouble) RoundTrip(req *http.Request) (*http.Response, error) {
	w := req.URL.Hostname()
	wd.mu.Lock()
	defer wd.mu.Unlock()

	if wd.offline[w] {
		return nil, fmt.Errorf("injected offline: %s", w)
	}
	p := req.URL.Path
	if strings.HasSuffix(p, "/chunks") {
		id := wd.identities[w]
		chunks := make([]map[string]any, 0, len(wd.chunks[w]))
		for cid, sc := range wd.chunks[w] {
			chunks = append(chunks, map[string]any{
				"object_id":          sc.fields["object_id"],
				"generation":         sc.fields["generation"],
				"chunk_id":           cid,
				"length_bytes":       sc.fields["length_bytes"],
				"expected_sha256":    sc.fields["sha256"],
				"state":              "committed",
				"operation_sequence": sc.fields["operation_sequence"],
				"last_verified_at":   nil,
			})
		}
		return jsonResp(200, map[string]any{
			"worker_id":  id.WorkerID,
			"storage_id": id.StorageID,
			"boot_id":    id.BootID,
			"chunks":     chunks,
		}, nil), nil
	}
	if strings.HasSuffix(p, "/tombstone") {
		parts := strings.Split(strings.Trim(p, "/"), "/")
		oid := parts[len(parts)-2]
		var body map[string]any
		raw, _ := io.ReadAll(req.Body)
		_ = json.Unmarshal(raw, &body)
		for cid, sc := range wd.chunks[w] {
			if sc.fields["object_id"] == oid {
				delete(wd.chunks[w], cid)
			}
		}
		id := wd.identities[w]
		body["object_id"] = oid
		body["worker_id"] = id.WorkerID
		body["storage_id"] = id.StorageID
		body["boot_id"] = id.BootID
		body["cleanup_complete"] = true
		return jsonResp(200, body, nil), nil
	}
	parts := strings.Split(strings.Trim(p, "/"), "/")
	cid := parts[len(parts)-1]
	if req.Method == http.MethodDelete {
		delete(wd.chunks[w], cid)
		return jsonResp(204, nil, nil), nil
	}
	if req.Method == http.MethodPut {
		data, _ := io.ReadAll(req.Body)
		id := wd.identities[w]
		var seq, epoch, length int64
		fmt.Sscanf(req.Header.Get("X-Operation-Sequence"), "%d", &seq)
		fmt.Sscanf(req.Header.Get("X-Controller-Epoch"), "%d", &epoch)
		fmt.Sscanf(req.Header.Get("X-Chunk-Length"), "%d", &length)
		fields := map[string]any{
			"object_id":          req.Header.Get("X-Object-ID"),
			"generation":         req.Header.Get("X-Object-Generation"),
			"operation_id":       req.Header.Get("X-Operation-ID"),
			"operation_sequence": seq,
			"controller_epoch":   epoch,
			"sha256":             req.Header.Get("X-Chunk-SHA256"),
			"length_bytes":       length,
			"chunk_id":           cid,
			"worker_id":          id.WorkerID,
			"storage_id":         id.StorageID,
			"boot_id":            id.BootID,
			"durable":            true,
		}
		wd.chunks[w][cid] = simChunk{fields: fields, data: data}
		return jsonResp(200, fields, nil), nil
	}
	sc, ok := wd.chunks[w][cid]
	mode := wd.getModes[w+"|"+cid]
	if mode == "missing" || !ok {
		return jsonResp(404, nil, nil), nil
	}
	data := append([]byte(nil), sc.data...)
	if mode == "corrupt" && len(data) > 0 {
		data[0] ^= 1
	}
	h := make(http.Header)
	h.Set("Content-Type", "application/octet-stream")
	h.Set("X-Chunk-SHA256", fmt.Sprint(sc.fields["sha256"]))
	h.Set("X-Chunk-Length", fmt.Sprint(sc.fields["length_bytes"]))
	return &http.Response{
		StatusCode: 200,
		Status:     "200 OK",
		Header:     h,
		Body:       io.NopCloser(bytes.NewReader(data)),
	}, nil
}

func startDoubleController(t *testing.T, dbPath string, wd *workerDouble) (*controller.App, *httptest.Server, func(float64)) {
	t.Helper()
	now := 100.0
	var clockMu sync.Mutex
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = dbPath
	cfg.ReconciliationIntervalSeconds = 60

	app := controller.NewApp(cfg,
		controller.WithTransport(wd),
		controller.WithRegistryClock(func() float64 {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}),
	)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("app.Start: %v", err)
	}
	ts := httptest.NewServer(app.Handler())
	t.Cleanup(func() {
		ts.Close()
		_ = app.Close()
	})
	return app, ts, func(delta float64) {
		clockMu.Lock()
		now += delta
		clockMu.Unlock()
	}
}

func doJSON(t *testing.T, ts *httptest.Server, method, path string, payload any) (*http.Response, []byte) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, ts.URL+path, body)
	if err != nil {
		t.Fatal(err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, out
}

func registerAllDouble(t *testing.T, app *controller.App, ts *httptest.Server, wd *workerDouble) {
	t.Helper()
	wd.mu.Lock()
	ids := make([]common.WorkerRegistration, 0, 4)
	for _, w := range common.WorkerIDs {
		ids = append(ids, wd.identities[w])
	}
	wd.mu.Unlock()
	for _, id := range ids {
		if r, b := doJSON(t, ts, "POST", "/internal/workers/register", id); r.StatusCode != 200 {
			t.Fatalf("register %s: %d %s", id.WorkerID, r.StatusCode, b)
		}
		hb := common.WorkerHeartbeat{
			WorkerID:             id.WorkerID,
			StorageID:            id.StorageID,
			BootID:               id.BootID,
			FreeBytes:            100_000_000,
			IntegrityReports:     []common.IntegrityReport{},
			IntegrityReportsMore: false,
		}
		if r, b := doJSON(t, ts, "POST", "/internal/workers/heartbeat", hb); r.StatusCode != 200 {
			t.Fatalf("heartbeat %s: %d %s", id.WorkerID, r.StatusCode, b)
		}
	}
	if err := app.Transfers().MaintenanceOnce(context.Background()); err != nil {
		t.Fatalf("MaintenanceOnce: %v", err)
	}
}

func uploadSample(t *testing.T, ts *httptest.Server, data []byte) common.ObjectMetadata {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="file"; filename="same.bin"`)
	h.Set("Content-Type", "application/x-test")
	pw, err := mw.CreatePart(h)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = pw.Write(data)
	_ = mw.WriteField("metadata", "{}")
	_ = mw.Close()

	req, _ := http.NewRequest("POST", ts.URL+"/api/v1/objects", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 201 {
		t.Fatalf("upload status=%d body=%s", resp.StatusCode, raw)
	}
	var m common.ObjectMetadata
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCorruptionRepairLogsAndDownloadProvesRepairedChunkUsed(t *testing.T) {
	wd := newWorkerDouble()
	app, ts, _ := startDoubleController(t, filepath.Join(t.TempDir(), "metadata.sqlite3"), wd)
	registerAllDouble(t, app, ts, wd)

	obj := uploadSample(t, ts, []byte("repaired-data-check"))
	oid := obj.ObjectID.String()
	cid := obj.Chunks[0].ChunkID.String()

	report := common.IntegrityReport{
		ReportID:   uuid.New(),
		ObjectID:   obj.ObjectID,
		Generation: obj.Generation,
		ChunkID:    obj.Chunks[0].ChunkID,
		ObservedAt: common.Now(),
		Outcome:    "corrupt",
	}
	wd.mu.Lock()
	wd.getModes["worker2|"+cid] = "corrupt"
	id2 := wd.identities["worker2"]
	wd.mu.Unlock()

	hb := common.WorkerHeartbeat{
		WorkerID:             id2.WorkerID,
		StorageID:            id2.StorageID,
		BootID:               id2.BootID,
		FreeBytes:            100_000_000,
		IntegrityReports:     []common.IntegrityReport{report},
		IntegrityReportsMore: false,
	}
	if r, b := doJSON(t, ts, "POST", "/internal/workers/heartbeat", hb); r.StatusCode != 200 {
		t.Fatalf("heartbeat status=%d body=%s", r.StatusCode, b)
	}
	_ = app.Transfers().MaintenanceOnce(context.Background())

	wd.mu.Lock()
	delete(wd.getModes, "worker2|"+cid)
	wd.mu.Unlock()

	if err := app.Transfers().AcquireLock(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := app.Transfers().Repairs().RunOnce(context.Background())
	app.Transfers().ReleaseLock()
	if err != nil {
		t.Fatalf("Repairs.RunOnce: %v", err)
	}

	_, statusBody := doJSON(t, ts, "GET", "/api/v1/admin/status", nil)
	var status map[string]any
	_ = json.Unmarshal(statusBody, &status)
	recent := status["recent_repairs"].([]any)
	if len(recent) != 1 {
		t.Fatalf("recent_repairs=%v", recent)
	}
	re := recent[0].(map[string]any)
	if re["chunk_id"] != cid || re["destination_worker_id"] != "worker2" || re["source_worker_id"] != "worker1" ||
		!strings.Contains(re["message"].(string), "was repaired from worker1") {
		t.Fatalf("unexpected repair entry: %v", re)
	}

	_, repairsBody := doJSON(t, ts, "GET", "/api/v1/admin/repairs?chunk_id="+cid, nil)
	var repairsResp map[string]any
	_ = json.Unmarshal(repairsBody, &repairsResp)
	if int(repairsResp["count"].(float64)) != 1 {
		t.Fatalf("repairs=%s", repairsBody)
	}

	dl, dlBody := doJSON(t, ts, "GET", "/api/v1/objects/"+oid, nil)
	if dl.StatusCode != 200 || string(dlBody) != "repaired-data-check" {
		t.Fatalf("dl status=%d body=%q", dl.StatusCode, dlBody)
	}
	if dl.Header.Get("X-Download-Used-Repaired-Chunk") != "true" {
		t.Fatalf("missing repaired header: %v", dl.Header)
	}
	if !strings.Contains(dl.Header.Get("X-Download-Summary"), "REPAIRED chunk") ||
		!strings.Contains(dl.Header.Get("X-Download-Summary"), "worker2") {
		t.Fatalf("summary=%q", dl.Header.Get("X-Download-Summary"))
	}
	var sources []map[string]any
	if err := json.Unmarshal([]byte(dl.Header.Get("X-Download-Chunk-Sources")), &sources); err != nil || len(sources) != 1 {
		t.Fatalf("sources=%q err=%v", dl.Header.Get("X-Download-Chunk-Sources"), err)
	}
	if sources[0]["chunk_id"] != cid || sources[0]["worker_id"] != "worker2" ||
		sources[0]["repaired"] != true || sources[0]["repaired_from"] != "worker1" ||
		sources[0]["repair_reason"] == nil {
		t.Fatalf("unexpected source provenance: %v", sources[0])
	}

	_, logsBody := doJSON(t, ts, "GET", "/api/v1/admin/logs?object_id="+oid+"&limit=200", nil)
	var logsResp map[string]any
	_ = json.Unmarshal(logsBody, &logsResp)
	seenEvents := map[string]bool{}
	for _, item := range logsResp["logs"].([]any) {
		seenEvents[item.(map[string]any)["event_type"].(string)] = true
	}
	for _, want := range []string{"UPLOAD_STARTED", "UPLOAD_PUBLISHED", "INTEGRITY_REPORT_RECEIVED",
		"REPAIR_STARTED", "CHUNK_REPAIRED", "WORKER_REPAIRED", "DOWNLOAD_STARTED", "DOWNLOAD_CHUNK_READ", "DOWNLOAD_COMPLETED"} {
		if !seenEvents[want] {
			t.Errorf("missing event %s in %v", want, seenEvents)
		}
	}

	_, repLogsBody := doJSON(t, ts, "GET", "/api/v1/admin/logs?event_type=CHUNK_REPAIRED", nil)
	var repLogs map[string]any
	_ = json.Unmarshal(repLogsBody, &repLogs)
	if int(repLogs["count"].(float64)) != 1 {
		t.Fatalf("repaired logs=%s", repLogsBody)
	}
	entry := repLogs["logs"].([]any)[0].(map[string]any)
	if !strings.Contains(entry["message"].(string), "CHUNK REPAIRED") ||
		entry["destination_worker_id"] != "worker2" || entry["source_worker_id"] != "worker1" {
		t.Fatalf("repaired log entry=%v", entry)
	}
}

func TestOutageRepairAndOfflineSQLiteLogViewer(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "metadata.sqlite3")
	wd := newWorkerDouble()
	app, ts, advance := startDoubleController(t, dbPath, wd)
	registerAllDouble(t, app, ts, wd)

	obj := uploadSample(t, ts, []byte("outage-test"))
	oid := obj.ObjectID.String()
	cid := obj.Chunks[0].ChunkID.String()

	wd.mu.Lock()
	wd.offline["worker2"] = true
	ids := []common.WorkerRegistration{wd.identities["worker1"], wd.identities["worker3"], wd.identities["worker4"]}
	wd.mu.Unlock()
	advance(6)
	for _, id := range ids {
		hb := common.WorkerHeartbeat{WorkerID: id.WorkerID, StorageID: id.StorageID, BootID: id.BootID,
			FreeBytes: 100_000_000, IntegrityReports: []common.IntegrityReport{}, IntegrityReportsMore: false}
		if r, _ := doJSON(t, ts, "POST", "/internal/workers/heartbeat", hb); r.StatusCode != 200 {
			t.Fatalf("beat %s", id.WorkerID)
		}
	}
	_ = app.Transfers().MaintenanceOnce(context.Background())

	_ = app.Transfers().AcquireLock(context.Background())
	err := app.Transfers().Repairs().RunOnce(context.Background())
	app.Transfers().ReleaseLock()
	if err != nil {
		t.Fatalf("repair: %v", err)
	}

	dl, _ := doJSON(t, ts, "GET", "/api/v1/objects/"+oid, nil)
	if dl.StatusCode != 200 || dl.Header.Get("X-Download-Used-Repaired-Chunk") != "true" {
		t.Fatalf("dl status=%d hdr=%v", dl.StatusCode, dl.Header)
	}
	var sources []map[string]any
	_ = json.Unmarshal([]byte(dl.Header.Get("X-Download-Chunk-Sources")), &sources)
	if sources[0]["worker_id"] != "worker3" || sources[0]["repaired"] != true ||
		sources[0]["repaired_from"] != "worker1" || sources[0]["repair_reason"] != "worker_outage" {
		t.Fatalf("sources=%v", sources)
	}

	// Stop controller and verify offline SQLite log viewer.
	ts.Close()
	_ = app.Close()

	var stdout, stderr bytes.Buffer
	if code := common.RunLogsCLI([]string{"--db", dbPath, "--event-type", "CHUNK_REPAIRED"}, &stdout, &stderr); code != 0 {
		t.Fatalf("logs cli code=%d err=%s", code, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "CHUNK_REPAIRED") || !strings.Contains(out, cid) || !strings.Contains(out, "worker3") {
		t.Fatalf("unexpected logs output: %s", out)
	}

	stdout.Reset()
	stderr.Reset()
	if code := common.RunLogsCLI([]string{"--db", dbPath, "--repairs", "--format", "json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("repairs cli code=%d err=%s", code, stderr.String())
	}
	var repairsJSON map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &repairsJSON); err != nil {
		t.Fatal(err)
	}
	if int(repairsJSON["count"].(float64)) != 1 ||
		repairsJSON["repairs"].([]any)[0].(map[string]any)["destination_worker_id"] != "worker3" {
		t.Fatalf("repairs json=%s", stdout.String())
	}
}

func TestWorkerSQLiteLogsRecordFaultInjectionScanAndRepair(t *testing.T) {
	cfg := worker.DefaultWorkerConfig("worker1", filepath.Join(t.TempDir(), "worker1"))
	app, err := worker.NewApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer func() {
		ts.Close()
		_ = app.Close()
	}()

	data := []byte("worker-integrity-bytes")
	digest := common.HexSHA256(data)
	oid, gen, cid := uuid.New(), uuid.New(), uuid.New()

	putHeaders := func(seq int64) map[string]string {
		return map[string]string{
			"Content-Type":         "application/octet-stream",
			"X-Object-ID":          oid.String(),
			"X-Object-Generation":  gen.String(),
			"X-Operation-ID":       uuid.New().String(),
			"X-Controller-Epoch":   "1",
			"X-Operation-Sequence": fmt.Sprintf("%d", seq),
			"X-Chunk-SHA256":       digest,
			"X-Chunk-Length":       fmt.Sprintf("%d", len(data)),
		}
	}
	doPut := func(seq int64) int {
		req, _ := http.NewRequest("PUT", ts.URL+"/internal/chunks/"+cid.String(), bytes.NewReader(data))
		for k, v := range putHeaders(seq) {
			req.Header.Set(k, v)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := doPut(1); code != 200 {
		t.Fatalf("initial put=%d", code)
	}

	if _, err := worker.CorruptChunk(cfg, oid, cid); err != nil {
		t.Fatalf("CorruptChunk: %v", err)
	}
	if err := app.Store().ScanOnce(); err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if code := doPut(2); code != 200 {
		t.Fatalf("repair put=%d", code)
	}

	resp, err := ts.Client().Get(ts.URL + "/internal/workers/worker1/logs?limit=100")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("logs status=%d", resp.StatusCode)
	}
	var payload map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&payload)
	events := map[string]bool{}
	for _, entry := range payload["logs"].([]any) {
		events[entry.(map[string]any)["event_type"].(string)] = true
	}
	for _, want := range []string{"WORKER_STARTED", "CHUNK_PUT_STORED", "FAULT_INJECTED", "SCAN_FAULT_DETECTED", "CHUNK_REPAIRED_ON_WORKER"} {
		if !events[want] {
			t.Errorf("missing worker event %s in %v", want, events)
		}
	}
}

func TestClientCLILogsRepairsAndDownloadProvenance(t *testing.T) {
	data := []byte("verified-bytes")
	digest := common.HexSHA256(data)
	oid, cid := uuid.New().String(), uuid.New().String()
	chunkSources := []map[string]any{{
		"ordinal":             0,
		"chunk_id":            cid,
		"worker_id":           "worker1",
		"repaired":            true,
		"repaired_from":       "worker2",
		"repaired_at":         "2026-12-14T12:00:00+00:00",
		"repair_reason":       "corrupt",
		"available_locations": []string{"worker1", "worker2"},
	}}
	logsPayload := map[string]any{
		"count": 1,
		"logs": []map[string]any{{
			"log_id":                42,
			"timestamp":             "2026-12-14T12:00:00+00:00",
			"level":                 "INFO",
			"component":             "controller.repair",
			"event_type":            "CHUNK_REPAIRED",
			"message":               fmt.Sprintf("CHUNK REPAIRED: chunk %s on worker1 repaired from worker2", cid),
			"object_id":             oid,
			"chunk_id":              cid,
			"worker_id":             "worker1",
			"source_worker_id":      "worker2",
			"destination_worker_id": "worker1",
			"details":               map[string]any{},
		}},
	}
	repairsPayload := map[string]any{
		"count": 1,
		"repairs": []map[string]any{{
			"repair_id":             1,
			"chunk_id":              cid,
			"object_id":             oid,
			"source_worker_id":      "worker2",
			"destination_worker_id": "worker1",
			"operation_id":          uuid.New().String(),
			"operation_sequence":    5,
			"reason":                "corrupt",
			"repaired_at":           "2026-12-14T12:00:00+00:00",
			"message":               fmt.Sprintf("Chunk %s on worker1 was repaired from worker2", cid),
		}},
	}

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/api/v1/objects/" + oid:
			srcBytes, _ := json.Marshal(chunkSources)
			h := make(http.Header)
			h.Set("Content-Length", fmt.Sprintf("%d", len(data)))
			h.Set("X-Download-Used-Repaired-Chunk", "true")
			h.Set("X-Download-Log-ID", "43")
			h.Set("X-Download-Summary", fmt.Sprintf("Built using 1/1 REPAIRED chunk(s): chunk 0 (%s) from worker1", cid))
			h.Set("X-Download-Chunk-Sources", string(srcBytes))
			return &http.Response{StatusCode: 200, Status: "200 OK", Header: h, Body: io.NopCloser(bytes.NewReader(data))}, nil
		case "/api/v1/admin/logs":
			if req.URL.Query().Get("event_type") != "CHUNK_REPAIRED" {
				t.Fatalf("unexpected query: %s", req.URL.RawQuery)
			}
			return jsonResp(200, logsPayload, nil), nil
		case "/api/v1/admin/repairs":
			return jsonResp(200, repairsPayload, nil), nil
		default:
			return nil, fmt.Errorf("unexpected %s %s", req.Method, req.URL.String())
		}
	})

	var stdout, stderr bytes.Buffer
	outFile := filepath.Join(t.TempDir(), "dl.bin")
	if code := client.Run([]string{"download", oid, outFile, "--sha256", digest}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("download code=%d err=%s", code, stderr.String())
	}
	var dlOut map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &dlOut); err != nil {
		t.Fatal(err)
	}
	if dlOut["used_repaired_chunks"] != true ||
		!strings.Contains(dlOut["message"].(string), "REPAIRED chunk") ||
		int(dlOut["download_log_id"].(float64)) != 43 {
		t.Fatalf("dlOut=%v", dlOut)
	}

	stdout.Reset()
	stderr.Reset()
	if code := client.Run([]string{"logs", "--event-type", "CHUNK_REPAIRED"}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("logs text code=%d err=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "CHUNK_REPAIRED") || !strings.Contains(stdout.String(), cid) {
		t.Fatalf("logs text=%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := client.Run([]string{"logs", "--event-type", "CHUNK_REPAIRED", "--format", "json"}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("logs json code=%d err=%s", code, stderr.String())
	}
	var gotLogs map[string]any
	_ = json.Unmarshal(stdout.Bytes(), &gotLogs)
	if int(gotLogs["count"].(float64)) != 1 {
		t.Fatalf("gotLogs=%v", gotLogs)
	}

	stdout.Reset()
	stderr.Reset()
	if code := client.Run([]string{"repairs"}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("repairs text code=%d err=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "CHUNK REPAIRED") || !strings.Contains(stdout.String(), "worker1") {
		t.Fatalf("repairs text=%s", stdout.String())
	}
}

// Keep unused time import check satisfied if needed
var _ = time.Second
