package controller_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

type storedChunk struct {
	fields map[string]any
	data   []byte
}

type workerDouble struct {
	mu             sync.Mutex
	identities     map[string]common.WorkerRegistration
	chunks         map[string]map[string]storedChunk
	puts           []map[string]any
	calls          [][3]string
	badInventory   map[string]common.WorkerRegistration
	badReceipt     map[string]any
	getModes       map[controller.PlacementKey]string
	offline        map[string]bool
	lostPutReplies int
	tombstones     map[string]map[string]map[string]any
	cleanupBad     bool
	observePut     func(fields map[string]any)
	observeGet     func(worker, cid string)
	inventoryReply func() *http.Response
	observeCleanup func(req *http.Request, body []byte)
	cleanupReply   func(req *http.Request, body []byte, orig *http.Response) (*http.Response, error)
}

func newWorkerDouble(identities []common.WorkerRegistration) *workerDouble {
	idMap := make(map[string]common.WorkerRegistration, len(identities))
	chunks := make(map[string]map[string]storedChunk, len(common.WorkerIDs))
	tombstones := make(map[string]map[string]map[string]any, len(common.WorkerIDs))
	for _, id := range identities {
		idMap[id.WorkerID] = id
	}
	for _, w := range common.WorkerIDs {
		chunks[w] = map[string]storedChunk{}
		tombstones[w] = map[string]map[string]any{}
	}
	return &workerDouble{
		identities:   idMap,
		chunks:       chunks,
		badInventory: map[string]common.WorkerRegistration{},
		getModes:     map[controller.PlacementKey]string{},
		offline:      map[string]bool{},
		tombstones:   tombstones,
	}
}

func jsonResponse(status int, v any, extraHeaders ...map[string]string) *http.Response {
	b, _ := json.Marshal(v)
	hdr := http.Header{"Content-Type": []string{"application/json"}}
	for _, h := range extraHeaders {
		for k, val := range h {
			hdr.Set(k, val)
		}
	}
	return &http.Response{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func (w *workerDouble) RoundTrip(req *http.Request) (*http.Response, error) {
	var reqBody []byte
	if req.Body != nil {
		var err error
		reqBody, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
	}

	worker := req.URL.Hostname()
	path := req.URL.Path

	w.mu.Lock()
	w.calls = append(w.calls, [3]string{worker, req.Method, path})
	if w.offline[worker] {
		w.mu.Unlock()
		return nil, errors.New("injected offline")
	}

	if strings.HasSuffix(path, "/chunks") {
		invReply := w.inventoryReply
		if invReply != nil {
			w.mu.Unlock()
			return invReply(), nil
		}
		identity := w.identities[worker]
		if bad, ok := w.badInventory[worker]; ok {
			identity = bad
		}
		invChunks := make([]common.InventoryChunk, 0, len(w.chunks[worker]))
		for cid, sc := range w.chunks[worker] {
			invChunks = append(invChunks, common.InventoryChunk{
				ObjectID:       uuid.MustParse(sc.fields["object_id"].(string)),
				Generation:     uuid.MustParse(sc.fields["generation"].(string)),
				ChunkID:        uuid.MustParse(cid),
				LengthBytes:    sc.fields["length_bytes"].(int64),
				ExpectedSHA256: sc.fields["sha256"].(string),
				State:          "committed",
				OperationSeq:   sc.fields["operation_sequence"].(int64),
			})
		}
		w.mu.Unlock()
		return jsonResponse(200, common.WorkerInventory{
			WorkerID:  identity.WorkerID,
			StorageID: identity.StorageID,
			BootID:    identity.BootID,
			Chunks:    invChunks,
		}), nil
	}

	if strings.HasSuffix(path, "/tombstone") {
		parts := strings.Split(strings.Trim(path, "/"), "/")
		oid := parts[len(parts)-2]
		var body map[string]any
		dec := json.NewDecoder(bytes.NewReader(reqBody))
		dec.UseNumber()
		_ = dec.Decode(&body)
		w.tombstones[worker][oid] = body
		for cid, sc := range w.chunks[worker] {
			if sc.fields["object_id"] == oid {
				delete(w.chunks[worker], cid)
			}
		}
		identity := w.identities[worker]
		bootID := identity.BootID.String()
		if w.cleanupBad {
			bootID = uuid.NewString()
		}
		receipt := map[string]any{
			"object_id":          oid,
			"generation":         body["generation"],
			"operation_id":       body["operation_id"],
			"controller_epoch":   body["controller_epoch"],
			"operation_sequence": body["operation_sequence"],
			"worker_id":          identity.WorkerID,
			"storage_id":         identity.StorageID.String(),
			"boot_id":            bootID,
			"cleanup_complete":   true,
		}
		obs := w.observeCleanup
		repHook := w.cleanupReply
		w.mu.Unlock()

		if obs != nil {
			obs(req, reqBody)
		}
		orig := jsonResponse(200, receipt)
		if repHook != nil {
			return repHook(req, reqBody, orig)
		}
		return orig, nil
	}

	parts := strings.Split(strings.Trim(path, "/"), "/")
	cid := parts[len(parts)-1]

	if req.Method == "DELETE" {
		delete(w.chunks[worker], cid)
		w.mu.Unlock()
		return &http.Response{
			StatusCode: 204,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	}

	if req.Method == "PUT" {
		opSeq, _ := strconv.ParseInt(req.Header.Get("X-Operation-Sequence"), 10, 64)
		epoch, _ := strconv.ParseInt(req.Header.Get("X-Controller-Epoch"), 10, 64)
		lenBytes, _ := strconv.ParseInt(req.Header.Get("X-Chunk-Length"), 10, 64)
		identity := w.identities[worker]
		fields := map[string]any{
			"object_id":          req.Header.Get("X-Object-ID"),
			"generation":         req.Header.Get("X-Object-Generation"),
			"operation_id":       req.Header.Get("X-Operation-ID"),
			"operation_sequence": opSeq,
			"controller_epoch":   epoch,
			"sha256":             req.Header.Get("X-Chunk-SHA256"),
			"length_bytes":       lenBytes,
			"chunk_id":           cid,
			"worker_id":          identity.WorkerID,
			"storage_id":         identity.StorageID.String(),
			"boot_id":            identity.BootID.String(),
			"durable":            true,
		}
		w.puts = append(w.puts, cloneMapForTest(fields))
		if _, tombstoned := w.tombstones[worker][fields["object_id"].(string)]; tombstoned {
			w.mu.Unlock()
			return &http.Response{
				StatusCode: 409,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		}
		dataCopy := append([]byte(nil), reqBody...)
		w.chunks[worker][cid] = storedChunk{fields: cloneMapForTest(fields), data: dataCopy}
		obs := w.observePut
		w.mu.Unlock()

		if obs != nil {
			obs(cloneMapForTest(fields))
		}

		w.mu.Lock()
		if w.lostPutReplies > 0 {
			w.lostPutReplies--
			w.mu.Unlock()
			return nil, context.DeadlineExceeded
		}
		for k, v := range w.badReceipt {
			fields[k] = v
		}
		w.mu.Unlock()
		return jsonResponse(200, fields), nil
	}

	// GET
	sc, ok := w.chunks[worker][cid]
	mode := w.getModes[controller.PlacementKey{ChunkID: cid, WorkerID: worker}]
	if mode == "missing" || !ok {
		w.mu.Unlock()
		return &http.Response{
			StatusCode: 404,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	}
	data := append([]byte(nil), sc.data...)
	fields := cloneMapForTest(sc.fields)
	obs := w.observeGet
	w.mu.Unlock()

	if obs != nil {
		obs(worker, cid)
	}
	switch mode {
	case "corrupt":
		data[0] ^= 1
	case "truncated":
		data = data[:len(data)-1]
	case "oversized":
		data = append(data, 'x')
	}
	hdr := http.Header{}
	hdr.Set("X-Chunk-SHA256", fields["sha256"].(string))
	hdr.Set("X-Chunk-Length", strconv.FormatInt(fields["length_bytes"].(int64), 10))
	if mode == "bad_headers" {
		hdr.Set("X-Chunk-SHA256", strings.Repeat("0", 64))
	}
	return &http.Response{
		StatusCode: 200,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(data)),
	}, nil
}

func cloneMapForTest(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

type testEnv struct {
	app     *controller.App
	ts      *httptest.Server
	nowMu   sync.Mutex
	nowVal  float64
	workers *workerDouble
}

func (e *testEnv) advance(delta float64) {
	e.nowMu.Lock()
	e.nowVal += delta
	e.nowMu.Unlock()
}

func startTestEnv(t *testing.T, workers *workerDouble, configure func(*common.ControllerConfig)) *testEnv {
	t.Helper()
	return startTestEnvAt(t, filepath.Join(t.TempDir(), "metadata.sqlite3"), workers, configure)
}

func startTestEnvAt(t *testing.T, dbPath string, workers *workerDouble, configure func(*common.ControllerConfig)) *testEnv {
	t.Helper()
	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = dbPath
	cfg.ReconciliationIntervalSeconds = 60
	if configure != nil {
		configure(&cfg)
	}
	env := &testEnv{nowVal: 100.0, workers: workers}
	clockFn := func() float64 {
		env.nowMu.Lock()
		v := env.nowVal
		env.nowMu.Unlock()
		return v
	}
	app := controller.NewApp(cfg, controller.WithTransport(workers), controller.WithRegistryClock(clockFn))
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	ts := httptest.NewServer(app.Handler())
	env.app = app
	env.ts = ts
	t.Cleanup(func() {
		ts.Close()
		_ = app.Close()
	})
	return env
}

func registerAll(t *testing.T, env *testEnv, more bool, free int64) {
	t.Helper()
	env.workers.mu.Lock()
	ids := make([]common.WorkerRegistration, 0, len(common.WorkerIDs))
	for _, w := range common.WorkerIDs {
		ids = append(ids, env.workers.identities[w])
	}
	env.workers.mu.Unlock()

	for _, id := range ids {
		resp, body := httpJSON(t, env.ts, "POST", "/internal/workers/register", id)
		if resp.StatusCode != 200 {
			t.Fatalf("register %s status=%d body=%s", id.WorkerID, resp.StatusCode, body)
		}
		if decodeMap(t, body)["state"] != "RECONCILING" {
			t.Fatalf("register state=%v", decodeMap(t, body)["state"])
		}
		hb := common.WorkerHeartbeat{
			WorkerID:             id.WorkerID,
			StorageID:            id.StorageID,
			BootID:               id.BootID,
			FreeBytes:            free,
			IntegrityReports:     []common.IntegrityReport{},
			IntegrityReportsMore: more,
		}
		resp, body = httpJSON(t, env.ts, "POST", "/internal/workers/heartbeat", hb)
		if resp.StatusCode != 200 {
			t.Fatalf("heartbeat %s status=%d body=%s", id.WorkerID, resp.StatusCode, body)
		}
	}
	if err := env.app.Transfers().MaintenanceOnce(context.Background()); err != nil {
		t.Fatalf("MaintenanceOnce: %v", err)
	}
}

func uploadMultipart(t *testing.T, ts *httptest.Server, filename, contentType string, data []byte, metaRaw *string) (*http.Response, []byte) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)

	if filename != "" || data != nil {
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename="%s"`, filename))
		if contentType != "" {
			h.Set("Content-Type", contentType)
		}
		pw, err := mw.CreatePart(h)
		if err != nil {
			t.Fatalf("CreatePart file: %v", err)
		}
		if _, err := pw.Write(data); err != nil {
			t.Fatalf("write file part: %v", err)
		}
	}
	if metaRaw != nil {
		if err := mw.WriteField("metadata", *metaRaw); err != nil {
			t.Fatalf("WriteField metadata: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("mw.Close: %v", err)
	}
	req, err := http.NewRequest("POST", ts.URL+"/api/v1/objects", &buf)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/objects: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return resp, body
}

func putObject(t *testing.T, ts *httptest.Server, data []byte, metadata map[string]any) (*http.Response, []byte) {
	t.Helper()
	if metadata == nil {
		metadata = map[string]any{}
	}
	b, _ := json.Marshal(metadata)
	metaStr := string(b)
	return uploadMultipart(t, ts, "same.bin", "application/x-test", data, &metaStr)
}

func TestDecimalBoundariesBinaryRoundTripAndDistinctPlacements(t *testing.T) {
	sizes := []int{0, 1, 999_999, 1_000_000, 1_000_001, 2_000_000, 2_000_001}
	for _, size := range sizes {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			data := make([]byte, size)
			for i := range data {
				data[i] = byte(i % 256)
			}
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			resp, _ := httpJSON(t, env.ts, "GET", "/health/ready", nil)
			if resp.StatusCode != 200 {
				t.Fatalf("/health/ready status=%d, want 200", resp.StatusCode)
			}

			resp, body := putObject(t, env.ts, data, map[string]any{"nested": map[string]any{"value": []any{true, nil, 3}}})
			if resp.StatusCode != 201 {
				t.Fatalf("upload status=%d body=%s", resp.StatusCode, body)
			}
			var manifest common.ObjectMetadata
			if err := json.Unmarshal(body, &manifest); err != nil {
				t.Fatalf("unmarshal manifest: %v", err)
			}
			h := sha256.Sum256(data)
			wantSHA := hex.EncodeToString(h[:])
			wantChunks := int64((size + 999_999) / 1_000_000)
			if manifest.SizeBytes != int64(size) || manifest.Checksum.Value != wantSHA || manifest.ChunkCount != wantChunks {
				t.Fatalf("manifest mismatch: %+v", manifest)
			}
			wantPairs := [][]string{
				{"worker1", "worker2"},
				{"worker2", "worker3"},
				{"worker3", "worker4"},
			}
			for i, c := range manifest.Chunks {
				if c.Ordinal != int64(i) {
					t.Fatalf("ordinal=%d, want %d", c.Ordinal, i)
				}
				if !reflect.DeepEqual(c.Locations, wantPairs[i]) {
					t.Fatalf("chunk %d locations=%v, want %v", i, c.Locations, wantPairs[i])
				}
			}

			dlResp, dlBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+manifest.ObjectID.String(), nil)
			if dlResp.StatusCode != 200 || !bytes.Equal(dlBody, data) {
				t.Fatalf("download status=%d len=%d, want 200 len=%d", dlResp.StatusCode, len(dlBody), len(data))
			}
			if dlResp.Header.Get("Content-Type") != "application/x-test" {
				t.Fatalf("content-type=%q", dlResp.Header.Get("Content-Type"))
			}
			if cl, _ := strconv.Atoi(dlResp.Header.Get("Content-Length")); cl != size {
				t.Fatalf("content-length=%d, want %d", cl, size)
			}
			if env.app.Transfers().TempBytes() != 0 {
				t.Fatalf("tempBytes=%d, want 0", env.app.Transfers().TempBytes())
			}

			otherResp, otherBody := putObject(t, env.ts, data, nil)
			if otherResp.StatusCode != 201 {
				t.Fatalf("second upload status=%d", otherResp.StatusCode)
			}
			var other common.ObjectMetadata
			_ = json.Unmarshal(otherBody, &other)
			if other.ObjectID == manifest.ObjectID || other.Generation == manifest.Generation {
				t.Fatalf("reused object/generation IDs")
			}
			chunkSet := map[uuid.UUID]bool{}
			for _, c := range manifest.Chunks {
				chunkSet[c.ChunkID] = true
			}
			for _, c := range other.Chunks {
				if chunkSet[c.ChunkID] {
					t.Fatalf("reused chunk ID %s", c.ChunkID)
				}
			}
		})
	}
}

func TestCheckedFallbackNeverReturnsCorruptBytes(t *testing.T) {
	modes := []string{"corrupt", "missing", "truncated", "oversized", "bad_headers"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, []byte("hello"), nil)
			var manifest common.ObjectMetadata
			_ = json.Unmarshal(body, &manifest)
			cid := manifest.Chunks[0].ChunkID.String()

			workers.mu.Lock()
			workers.getModes[controller.PlacementKey{ChunkID: cid, WorkerID: "worker1"}] = mode
			workers.mu.Unlock()

			resp, got := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+manifest.ObjectID.String(), nil)
			if resp.StatusCode != 200 || string(got) != "hello" {
				t.Fatalf("status=%d got=%q", resp.StatusCode, got)
			}
			faults, _ := env.app.Store().FaultyPlacements()
			if !faults[controller.PlacementKey{ChunkID: cid, WorkerID: "worker1"}] {
				t.Fatalf("expected fault on worker1")
			}

			workers.mu.Lock()
			workers.getModes[controller.PlacementKey{ChunkID: cid, WorkerID: "worker2"}] = "corrupt"
			workers.mu.Unlock()

			failResp, failBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+manifest.ObjectID.String(), nil)
			if failResp.StatusCode != 503 || decodeMap(t, failBody)["error"].(map[string]any)["code"] != "no_valid_copy" {
				t.Fatalf("fail status=%d body=%s", failResp.StatusCode, failBody)
			}
			if env.app.Transfers().TempBytes() != 0 {
				t.Fatalf("tempBytes=%d, want 0", env.app.Transfers().TempBytes())
			}
		})
	}
}

func TestLaterChunkFailureReturnsJSONBeforeSuccess(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, func(c *common.ControllerConfig) { c.ChunkSizeBytes = 4 })
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("abcdefgh"), nil)
	var manifest common.ObjectMetadata
	_ = json.Unmarshal(body, &manifest)
	last := manifest.Chunks[len(manifest.Chunks)-1]

	workers.mu.Lock()
	for _, w := range last.Locations {
		workers.getModes[controller.PlacementKey{ChunkID: last.ChunkID.String(), WorkerID: w}] = "missing"
	}
	workers.mu.Unlock()

	resp, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+manifest.ObjectID.String(), nil)
	if resp.StatusCode != 503 || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("status=%d ct=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if env.app.Transfers().TempBytes() != 0 {
		t.Fatalf("tempBytes=%d, want 0", env.app.Transfers().TempBytes())
	}
}

func TestInvalidReceiptHidesUploadAndTracksTerminalCleanup(t *testing.T) {
	bads := []struct {
		name string
		bad  map[string]any
	}{
		{"durable_false", map[string]any{"durable": false}},
		{"durable_1", map[string]any{"durable": 1}},
		{"boot_id", map[string]any{"boot_id": uuid.NewString()}},
		{"storage_id", map[string]any{"storage_id": uuid.NewString()}},
		{"sha256", map[string]any{"sha256": strings.Repeat("0", 64)}},
		{"length_bytes", map[string]any{"length_bytes": 4}},
		{"operation_id", map[string]any{"operation_id": uuid.NewString()}},
		{"operation_sequence", map[string]any{"operation_sequence": 900}},
		{"controller_epoch", map[string]any{"controller_epoch": 90}},
		{"worker_id", map[string]any{"worker_id": "worker4"}},
	}

	for _, tc := range bads {
		t.Run(tc.name, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			var obsMu sync.Mutex
			var observed []uuid.UUID
			workers.mu.Lock()
			workers.badReceipt = tc.bad
			workers.observePut = func(fields map[string]any) {
				oid := uuid.MustParse(fields["object_id"].(string))
				_, err := env.app.Store().GetManifest(oid, false)
				assertAPIError(t, err, 404, "")
				obsMu.Lock()
				observed = append(observed, oid)
				obsMu.Unlock()
			}
			workers.mu.Unlock()

			resp, _ := putObject(t, env.ts, []byte("hello"), nil)
			if resp.StatusCode != 503 {
				t.Fatalf("status=%d, want 503", resp.StatusCode)
			}
			obsMu.Lock()
			oid := observed[0]
			obsMu.Unlock()

			st, _ := env.app.Store().ObjectState(oid)
			if st != "DELETING" && st != "DELETED" {
				t.Fatalf("state=%q", st)
			}
			getResp, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String(), nil)
			if getResp.StatusCode != 404 {
				t.Fatalf("get status=%d, want 404", getResp.StatusCode)
			}
			if err := env.app.Transfers().MaintenanceOnce(context.Background()); err != nil {
				t.Fatalf("MaintenanceOnce: %v", err)
			}
			cleanup, _ := env.app.Store().PendingCleanup()
			if len(cleanup) != 0 {
				t.Fatalf("pending cleanup=%v", cleanup)
			}
			st, _ = env.app.Store().ObjectState(oid)
			if st != "DELETED" {
				t.Fatalf("state=%q, want DELETED", st)
			}
			workers.mu.Lock()
			for _, w := range common.WorkerIDs {
				if len(workers.chunks[w]) != 0 || workers.tombstones[w][oid.String()] == nil {
					workers.mu.Unlock()
					t.Fatalf("worker %s cleanup incomplete", w)
				}
			}
			workers.mu.Unlock()
		})
	}
}

func TestAmbiguousPutReusesDurableOperationAndSequence(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	workers.mu.Lock()
	workers.lostPutReplies = 1
	workers.mu.Unlock()

	resp, body := putObject(t, env.ts, []byte("hello"), nil)
	if resp.StatusCode != 201 {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	workers.mu.Lock()
	if !reflect.DeepEqual(workers.puts[0], workers.puts[1]) {
		workers.mu.Unlock()
		t.Fatalf("puts[0]=%v != puts[1]=%v", workers.puts[0], workers.puts[1])
	}
	workers.mu.Unlock()
	ops, _ := env.app.Store().PendingOperations()
	if len(ops) != 0 {
		t.Fatalf("pending ops=%d, want 0", len(ops))
	}
}

func TestCapacitySkipsWorkersAndReservesSpaceBetweenChunks(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, func(c *common.ControllerConfig) { c.ChunkSizeBytes = 4 })
	registerAll(t, env, false, 4)

	resp, body := putObject(t, env.ts, []byte("abcdefgh"), nil)
	if resp.StatusCode != 201 {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)
	if !reflect.DeepEqual(m.Chunks[0].Locations, []string{"worker1", "worker2"}) ||
		!reflect.DeepEqual(m.Chunks[1].Locations, []string{"worker3", "worker4"}) {
		t.Fatalf("locations=%v %v", m.Chunks[0].Locations, m.Chunks[1].Locations)
	}
	resp2, _ := putObject(t, env.ts, []byte("hello"), nil)
	if resp2.StatusCode != 503 {
		t.Fatalf("status=%d, want 503", resp2.StatusCode)
	}
}

func TestExpiryExcludesReadsAndPlacementUntilReconciled(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)

	env.advance(6)
	eligible, _ := env.app.Registry().EligibleWorkerIDs()
	if len(eligible) != 0 {
		t.Fatalf("eligible=%v, want []", eligible)
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil); r.StatusCode != 503 {
		t.Fatalf("get status=%d, want 503", r.StatusCode)
	}
	if r, _ := putObject(t, env.ts, []byte("hello"), nil); r.StatusCode != 503 {
		t.Fatalf("put status=%d, want 503", r.StatusCode)
	}

	workers.mu.Lock()
	for w, id := range workers.identities {
		bad := id
		bad.BootID = uuid.New()
		workers.badInventory[w] = bad
	}
	ids := make([]common.WorkerRegistration, 0, 4)
	for _, w := range common.WorkerIDs {
		ids = append(ids, workers.identities[w])
	}
	workers.mu.Unlock()

	for _, id := range ids {
		hb := makeHeartbeat(id)
		hb.FreeBytes = 100
		_, hbBody := httpJSON(t, env.ts, "POST", "/internal/workers/heartbeat", hb)
		if decodeMap(t, hbBody)["state"] != "RECONCILING" {
			t.Fatalf("state=%v", decodeMap(t, hbBody)["state"])
		}
	}
	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	eligible, _ = env.app.Registry().EligibleWorkerIDs()
	if len(eligible) != 0 {
		t.Fatalf("eligible=%v, want []", eligible)
	}
}

func TestInventoryIdentityConflictsCannotEstablishHealth(t *testing.T) {
	cases := []struct {
		name  string
		apply func(*common.WorkerRegistration)
	}{
		{"worker_id", func(r *common.WorkerRegistration) { r.WorkerID = "worker4" }},
		{"storage_id", func(r *common.WorkerRegistration) { r.StorageID = uuid.New() }},
		{"boot_id", func(r *common.WorkerRegistration) { r.BootID = uuid.New() }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			bad := workers.identities["worker1"]
			tc.apply(&bad)
			workers.badInventory["worker1"] = bad

			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			eligible, _ := env.app.Registry().EligibleWorkerIDs()
			for _, w := range eligible {
				if w == "worker1" {
					t.Fatalf("worker1 should not be eligible")
				}
			}
			if env.app.Transfers().ReconciliationErrors()["worker1"] != "identity_conflict" {
				t.Fatalf("err=%q, want identity_conflict", env.app.Transfers().ReconciliationErrors()["worker1"])
			}
		})
	}
}

func TestInventoryHashConflictPreservesExpectedHashAfterRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "metadata.sqlite3")
	workers := newWorkerDouble(makeIdentities())

	env1 := startTestEnvAt(t, dbPath, workers, nil)
	registerAll(t, env1, false, 100_000_000)
	_, body := putObject(t, env1.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)
	epoch := env1.app.Store().Epoch()
	env1.ts.Close()
	_ = env1.app.Close()

	cid := m.Chunks[0].ChunkID.String()
	workers.mu.Lock()
	sc := workers.chunks["worker1"][cid]
	sc.fields["sha256"] = strings.Repeat("0", 64)
	workers.chunks["worker1"][cid] = sc
	for w, id := range workers.identities {
		id.BootID = uuid.New()
		workers.identities[w] = id
	}
	workers.mu.Unlock()

	env2 := startTestEnvAt(t, dbPath, workers, nil)
	if env2.app.Store().Epoch() != epoch+1 {
		t.Fatalf("epoch=%d, want %d", env2.app.Store().Epoch(), epoch+1)
	}
	if el, _ := env2.app.Registry().EligibleWorkerIDs(); len(el) != 0 {
		t.Fatalf("eligible=%v, want []", el)
	}
	registerAll(t, env2, false, 100_000_000)
	for _, w := range mustEligible(t, env2.app.Registry()) {
		if w == "worker1" {
			t.Fatalf("worker1 should not be eligible")
		}
	}
	gotM, _ := env2.app.Store().GetManifest(m.ObjectID, false)
	if gotM.Chunks[0].SHA256 != common.HexSHA256([]byte("hello")) {
		t.Fatalf("expected hash altered")
	}
	dlResp, dlBody := httpJSON(t, env2.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil)
	if dlResp.StatusCode != 200 || string(dlBody) != "hello" {
		t.Fatalf("download status=%d body=%q", dlResp.StatusCode, dlBody)
	}
	_, upBody := putObject(t, env2.ts, []byte("hello"), nil)
	var uploaded common.ObjectMetadata
	_ = json.Unmarshal(upBody, &uploaded)

	workers.mu.Lock()
	var minNew, maxOld int64 = 1 << 62, -1
	for _, p := range workers.puts {
		seq := p["operation_sequence"].(int64)
		if p["object_id"] == uploaded.ObjectID.String() && seq < minNew {
			minNew = seq
		}
		if p["object_id"] == m.ObjectID.String() && seq > maxOld {
			maxOld = seq
		}
	}
	workers.mu.Unlock()
	if minNew <= maxOld {
		t.Fatalf("minNew=%d <= maxOld=%d", minNew, maxOld)
	}
}

func mustEligible(t *testing.T, r *controller.WorkerRegistry) []string {
	t.Helper()
	el, err := r.EligibleWorkerIDs()
	if err != nil {
		t.Fatalf("EligibleWorkerIDs: %v", err)
	}
	return el
}

func TestReportBacklogBlocksHealthUntilDrained(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, true, 100_000_000)

	if el := mustEligible(t, env.app.Registry()); len(el) != 0 {
		t.Fatalf("eligible=%v, want []", el)
	}
	hb := makeHeartbeat(workers.identities["worker1"])
	hb.FreeBytes = 100
	httpJSON(t, env.ts, "POST", "/internal/workers/heartbeat", hb)
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	if el := mustEligible(t, env.app.Registry()); !reflect.DeepEqual(el, []string{"worker1"}) {
		t.Fatalf("eligible=%v, want [worker1]", el)
	}
}

func TestStartupAbortsInterruptedUploadAndReplaysCleanup(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "metadata.sqlite3")
	workers := newWorkerDouble(makeIdentities())

	store, err := controller.NewMetadataStore(dbPath)
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	for _, id := range workers.identities {
		if err := store.Register(id); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	manifest := makeManifest([]byte("abcd"), 4)
	if err := store.CreateUpload(manifest); err != nil {
		t.Fatalf("CreateUpload: %v", err)
	}
	op, err := store.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent: %v", err)
	}
	// Remote effect happened but receipt never reached SQLite.
	workers.chunks["worker1"][manifest.Chunks[0].ChunkID.String()] = storedChunk{fields: op, data: []byte("abcd")}
	oldEpoch := store.Epoch()
	_ = store.Close()

	workers.offline["worker4"] = true
	env1 := startTestEnvAt(t, dbPath, workers, nil)
	if env1.app.Store().Epoch() != oldEpoch+1 {
		t.Fatalf("epoch=%d, want %d", env1.app.Store().Epoch(), oldEpoch+1)
	}
	if st, _ := env1.app.Store().ObjectState(manifest.ObjectID); st != "DELETING" {
		t.Fatalf("state=%q, want DELETING", st)
	}
	registerAll(t, env1, false, 100_000_000)

	pending, _ := env1.app.Store().PendingCleanup()
	if len(pending) != 1 || pending[0]["object_id"] != manifest.ObjectID.String() || pending[0]["worker_id"] != "worker4" || pending[0]["acknowledged"] != int64(0) {
		t.Fatalf("pending=%v", pending)
	}
	for _, w := range mustEligible(t, env1.app.Registry()) {
		if w == "worker4" {
			t.Fatalf("worker4 should not be eligible")
		}
	}
	if r, _ := httpJSON(t, env1.ts, "GET", "/api/v1/objects/"+manifest.ObjectID.String(), nil); r.StatusCode != 404 {
		t.Fatalf("get status=%d, want 404", r.StatusCode)
	}
	tombstone, err := env1.app.Store().CleanupIntent(manifest.ObjectID)
	if err != nil {
		t.Fatalf("CleanupIntent: %v", err)
	}
	if tombstone["operation_sequence"].(int64) <= op["operation_sequence"].(int64) ||
		tombstone["controller_epoch"].(int64) <= op["controller_epoch"].(int64) {
		t.Fatalf("tombstone not fenced")
	}
	env1.ts.Close()
	_ = env1.app.Close()

	workers.mu.Lock()
	workers.offline = map[string]bool{}
	workers.mu.Unlock()

	env2 := startTestEnvAt(t, dbPath, workers, nil)
	registerAll(t, env2, false, 100_000_000)
	if pc, _ := env2.app.Store().PendingCleanup(); len(pc) != 0 {
		t.Fatalf("pending cleanup=%v", pc)
	}
	if po, _ := env2.app.Store().PendingOperations(); len(po) != 0 {
		t.Fatalf("pending ops=%v", po)
	}
	if st, _ := env2.app.Store().ObjectState(manifest.ObjectID); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}
	workers.mu.Lock()
	for _, w := range common.WorkerIDs {
		if len(workers.chunks[w]) != 0 {
			workers.mu.Unlock()
			t.Fatalf("worker %s still has chunks", w)
		}
	}
	if workers.tombstones["worker4"][manifest.ObjectID.String()]["controller_epoch"].(json.Number).String() != strconv.FormatInt(env2.app.Store().Epoch(), 10) {
		workers.mu.Unlock()
		t.Fatalf("tombstone epoch mismatch")
	}
	workers.mu.Unlock()
}

func TestCleanupReceiptRequiresCurrentBootAndRetriesKeepIdentity(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	workers.mu.Lock()
	workers.cleanupBad = true
	workers.mu.Unlock()
	manifest := makeManifest([]byte("abcdef"), 4)
	_ = env.app.Store().CreateUpload(manifest)
	op, _ := env.app.Store().BeginDeletion(manifest.ObjectID, common.WorkerIDs[:], false)
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	if pc, _ := env.app.Store().PendingCleanup(); len(pc) != 4 {
		t.Fatalf("pending cleanup=%d, want 4", len(pc))
	}
	if el := mustEligible(t, env.app.Registry()); len(el) != 0 {
		t.Fatalf("eligible=%v, want []", el)
	}

	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	workers.mu.Lock()
	for _, w := range common.WorkerIDs {
		if workers.tombstones[w][manifest.ObjectID.String()]["operation_id"] != op["operation_id"] {
			workers.mu.Unlock()
			t.Fatalf("operation_id changed on retry for %s", w)
		}
	}
	workers.cleanupBad = false
	workers.mu.Unlock()

	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	if pc, _ := env.app.Store().PendingCleanup(); len(pc) != 0 {
		t.Fatalf("pending cleanup=%v", pc)
	}
}

func TestInvalidCustomMetadataIs400(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	for _, raw := range []string{"[]", "null", "5", "broken", `{"x": NaN}`, `{"x": 1e999}`} {
		resp, body := uploadMultipart(t, env.ts, "x", "", []byte("x"), &raw)
		if resp.StatusCode != 400 || decodeMap(t, body)["error"].(map[string]any)["code"] != "invalid_request" {
			t.Fatalf("raw=%q status=%d body=%s", raw, resp.StatusCode, body)
		}
	}
}

func TestUnknownInvalidIDAndMissingFileErrors(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)

	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+uuid.NewString(), nil); r.StatusCode != 404 {
		t.Fatalf("unknown id status=%d, want 404", r.StatusCode)
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/not-a-uuid", nil); r.StatusCode != 400 {
		t.Fatalf("invalid id status=%d, want 400", r.StatusCode)
	}
	meta := "{}"
	if r, _ := uploadMultipart(t, env.ts, "", "", nil, &meta); r.StatusCode != 400 {
		t.Fatalf("missing file status=%d, want 400", r.StatusCode)
	}
}

type failingResponseWriter struct {
	hdr http.Header
}

func (f *failingResponseWriter) Header() http.Header {
	if f.hdr == nil {
		f.hdr = http.Header{}
	}
	return f.hdr
}
func (f *failingResponseWriter) Write([]byte) (int, error) {
	return 0, errors.New("injected send failure")
}
func (f *failingResponseWriter) WriteHeader(int) {}

func TestQuotasAndSpoolCleanupOnResponseSendFailure(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, func(c *common.ControllerConfig) {
		c.DownloadTempQuotaBytes = 5
		c.UploadMaxBytes = 10
	})
	registerAll(t, env, false, 100_000_000)

	if r, _ := putObject(t, env.ts, []byte("01234567890"), nil); r.StatusCode != 400 {
		t.Fatalf("11 bytes status=%d, want 400", r.StatusCode)
	}
	if r, _ := putObject(t, env.ts, bytes.Repeat([]byte("x"), 70_000), nil); r.StatusCode != 400 {
		t.Fatalf("70k bytes status=%d, want 400", r.StatusCode)
	}

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)

	dl, err := env.app.Transfers().Download(context.Background(), m.ObjectID)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if env.app.Transfers().TempBytes() != 5 {
		t.Fatalf("tempBytes=%d, want 5", env.app.Transfers().TempBytes())
	}

	blockedResp, blockedBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil)
	if blockedResp.StatusCode != 503 || decodeMap(t, blockedBody)["error"].(map[string]any)["code"] != "temporary_capacity" {
		t.Fatalf("blocked status=%d body=%s", blockedResp.StatusCode, blockedBody)
	}

	if err := dl.WriteToResponse(&failingResponseWriter{}); err == nil {
		t.Fatalf("expected send failure")
	}
	if !dl.Closed() || env.app.Transfers().TempBytes() != 0 {
		t.Fatalf("closed=%v tempBytes=%d", dl.Closed(), env.app.Transfers().TempBytes())
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil); r.StatusCode != 200 {
		t.Fatalf("after release status=%d, want 200", r.StatusCode)
	}
}

func TestWorkerChangeOrTerminalFenceDuringPutPreventsPublication(t *testing.T) {
	for _, change := range []string{"boot", "expiry", "tombstone"} {
		t.Run(change, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			var seenMu sync.Mutex
			var seen []uuid.UUID
			workers.mu.Lock()
			workers.observePut = func(fields map[string]any) {
				seenMu.Lock()
				if len(seen) > 0 {
					seenMu.Unlock()
					return
				}
				oid := uuid.MustParse(fields["object_id"].(string))
				seen = append(seen, oid)
				seenMu.Unlock()

				switch change {
				case "boot":
					workers.mu.Lock()
					id := workers.identities["worker1"]
					id.BootID = uuid.New()
					workers.identities["worker1"] = id
					workers.mu.Unlock()
					_, _ = env.app.Registry().Register(id)
				case "expiry":
					env.advance(6)
				case "tombstone":
					_, _ = env.app.Store().BeginDeletion(oid, common.WorkerIDs[:], false)
				}
			}
			workers.mu.Unlock()

			resp, body := putObject(t, env.ts, []byte("hello"), nil)
			if resp.StatusCode != 503 {
				t.Fatalf("status=%d body=%s, want 503", resp.StatusCode, body)
			}
			oid := seen[0]
			if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 404 {
				t.Fatalf("get status=%d, want 404", r.StatusCode)
			}
			if st, _ := env.app.Store().ObjectState(oid); st == "ACTIVE" {
				t.Fatalf("state=ACTIVE")
			}
			m, _ := env.app.Store().GetManifest(oid, true)
			if m.Checksum.Value != common.HexSHA256([]byte("hello")) {
				t.Fatalf("checksum mismatch")
			}
		})
	}
}

func TestReconciliationDiscardsCheckedReadAfterNewRegistration(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)

	var changedMu sync.Mutex
	var changed []string
	workers.mu.Lock()
	workers.observeGet = func(worker, cid string) {
		changedMu.Lock()
		defer changedMu.Unlock()
		if worker == "worker1" && len(changed) == 0 {
			changed = append(changed, cid)
			workers.mu.Lock()
			id := workers.identities[worker]
			workers.mu.Unlock()
			_, _ = env.app.Registry().Register(id)
		}
	}
	workers.mu.Unlock()

	env.app.Registry().Invalidate("worker1")
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	if len(changed) == 0 {
		t.Fatalf("expected observeGet to trigger")
	}
	for _, w := range mustEligible(t, env.app.Registry()) {
		if w == "worker1" {
			t.Fatalf("worker1 should not be eligible")
		}
	}
	if env.app.Transfers().ReconciliationErrors()["worker1"] != "stale_operation" {
		t.Fatalf("err=%q, want stale_operation", env.app.Transfers().ReconciliationErrors()["worker1"])
	}

	workers.mu.Lock()
	workers.observeGet = nil
	workers.mu.Unlock()
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	found := false
	for _, w := range mustEligible(t, env.app.Registry()) {
		if w == "worker1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("worker1 should be eligible")
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil); r.StatusCode != 200 {
		t.Fatalf("download status=%d, want 200", r.StatusCode)
	}
}

func TestReconciliationTracksMissingCopyAndRechecksReturningCopy(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)
	cid := m.Chunks[0].ChunkID.String()

	workers.mu.Lock()
	saved := workers.chunks["worker1"][cid]
	delete(workers.chunks["worker1"], cid)
	workers.mu.Unlock()

	env.app.Registry().Invalidate("worker1")
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	faults, _ := env.app.Store().FaultyPlacements()
	if !faults[controller.PlacementKey{ChunkID: cid, WorkerID: "worker1"}] {
		t.Fatalf("expected fault on worker1")
	}
	if r, got := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil); r.StatusCode != 200 || string(got) != "hello" {
		t.Fatalf("download status=%d got=%q", r.StatusCode, got)
	}

	workers.mu.Lock()
	workers.chunks["worker1"][cid] = saved
	id1 := workers.identities["worker1"]
	workers.mu.Unlock()

	_, _ = env.app.Registry().Register(id1)
	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	faults, _ = env.app.Store().FaultyPlacements()
	if faults[controller.PlacementKey{ChunkID: cid, WorkerID: "worker1"}] {
		t.Fatalf("fault should be cleared")
	}
}

func TestInventoryFailureDoesNotMakeWorkerHealthy(t *testing.T) {
	for _, kind := range []string{"malformed", "oversized", "redirect", "unknown_chunk"} {
		t.Run(kind, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			switch kind {
			case "malformed":
				workers.inventoryReply = func() *http.Response {
					return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("broken-json"))}
				}
			case "oversized":
				workers.inventoryReply = func() *http.Response {
					return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(strings.Repeat(" ", 1025)))}
				}
			case "redirect":
				workers.inventoryReply = func() *http.Response {
					return &http.Response{StatusCode: 302, Header: http.Header{"Location": []string{"http://untrusted/inventory"}}, Body: io.NopCloser(strings.NewReader(""))}
				}
			case "unknown_chunk":
				workers.chunks["worker1"][uuid.NewString()] = storedChunk{
					fields: map[string]any{
						"object_id":          uuid.NewString(),
						"generation":         uuid.NewString(),
						"length_bytes":       int64(1),
						"sha256":             common.HexSHA256([]byte("x")),
						"operation_sequence": int64(1),
					},
					data: []byte("x"),
				}
			}

			env := startTestEnv(t, workers, func(c *common.ControllerConfig) { c.InventoryMaxBytes = 1024 })
			registerAll(t, env, false, 100_000_000)

			for _, w := range mustEligible(t, env.app.Registry()) {
				if w == "worker1" {
					t.Fatalf("worker1 should not be eligible")
				}
			}
			workers.mu.Lock()
			for _, c := range workers.calls {
				if !common.IsValidWorkerID(c[0]) {
					workers.mu.Unlock()
					t.Fatalf("unexpected call target %q", c[0])
				}
			}
			workers.mu.Unlock()
		})
	}
}

func TestDownloadTempfileDiskFailureReleasesQuota(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)

	env.app.Transfers().NewTempFile = func(string) (*os.File, error) {
		return nil, errors.New("injected disk failure")
	}
	resp, errBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil)
	if resp.StatusCode != 503 || decodeMap(t, errBody)["error"].(map[string]any)["code"] != "temporary_storage_unavailable" {
		t.Fatalf("status=%d body=%s", resp.StatusCode, errBody)
	}
	if env.app.Transfers().TempBytes() != 0 {
		t.Fatalf("tempBytes=%d, want 0", env.app.Transfers().TempBytes())
	}
}

func TestCompleteDigestIsCheckedEvenWhenChunkDigestsMatch(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(body, &m)

	if err := env.app.Store().WithTx(func(conn *sql.Conn) error {
		_, err := conn.ExecContext(context.Background(), "UPDATE objects SET sha256=? WHERE object_id=?", strings.Repeat("0", 64), m.ObjectID.String())
		return err
	}); err != nil {
		t.Fatalf("corrupt digest: %v", err)
	}
	resp, errBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+m.ObjectID.String(), nil)
	if resp.StatusCode != 503 || decodeMap(t, errBody)["error"].(map[string]any)["code"] != "object_corrupt" {
		t.Fatalf("status=%d body=%s", resp.StatusCode, errBody)
	}
	if env.app.Transfers().TempBytes() != 0 {
		t.Fatalf("tempBytes=%d, want 0", env.app.Transfers().TempBytes())
	}
}

func TestOverallHTTPDeadlineRetriesAreBoundedAndKeepPutIdentity(t *testing.T) {
	var seenMu sync.Mutex
	var seen []string
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seenMu.Lock()
		seen = append(seen, req.Header.Get("X-Operation-ID"))
		seenMu.Unlock()
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-time.After(10 * time.Second):
			return nil, errors.New("unexpected")
		}
	})

	cfg := common.DefaultControllerConfig()
	cfg.DatabasePath = filepath.Join(t.TempDir(), "deadline.sqlite3")
	cfg.HTTPTimeoutSeconds = 0.01
	store, err := controller.NewMetadataStore(cfg.DatabasePath)
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	defer store.Close()

	client := controller.NewWorkerHTTPClient(cfg, rt)
	coordinator := controller.NewTransfers(store, controller.NewWorkerRegistry(store, cfg), client, cfg)
	opID := uuid.NewString()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = coordinator.Request(ctx, "PUT", "worker1", "/internal/chunks/x", []byte("x"), map[string]string{"X-Operation-ID": opID}, 100)
	assertAPIError(t, err, 503, "")

	seenMu.Lock()
	if !reflect.DeepEqual(seen, []string{opID, opID}) {
		seenMu.Unlock()
		t.Fatalf("seen=%v, want [%s %s]", seen, opID, opID)
	}
	seenMu.Unlock()
}

func TestSchemaOneUpgradePreservesManifestAndIntents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "upgrade.sqlite3")
	identities := makeIdentities()
	manifest := makeManifest([]byte("abcdef"), 4)

	store1, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 1: %v", err)
	}
	for _, id := range identities {
		_ = store1.Register(id)
	}
	_ = store1.CreateUpload(manifest)
	op, _ := store1.CreatePutIntent(manifest.ObjectID, manifest.Chunks[0].ChunkID, "worker1", false, false)
	if err := store1.WithTx(func(conn *sql.Conn) error {
		for _, stmt := range []string{
			"DROP TABLE placement_faults",
			"DROP TABLE placement_rotation",
			"PRAGMA user_version=1",
		} {
			if _, err := conn.ExecContext(context.Background(), stmt); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("downgrade: %v", err)
	}
	_ = store1.Close()

	store2, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 2: %v", err)
	}
	defer store2.Close()

	got, err := store2.GetManifest(manifest.ObjectID, true)
	if err != nil || got.ObjectID != manifest.ObjectID {
		t.Fatalf("GetManifest: %v", err)
	}
	ops, err := store2.PendingOperations()
	if err != nil || !reflect.DeepEqual(ops, []map[string]any{op}) {
		t.Fatalf("ops=%v err=%v, want [%v]", ops, err, op)
	}
	faults, err := store2.FaultyPlacements()
	if err != nil || len(faults) != 0 {
		t.Fatalf("faults=%v err=%v", faults, err)
	}
	cursor, err := store2.NextPlacementCursor()
	if err != nil || cursor != 0 {
		t.Fatalf("cursor=%d err=%v, want 0", cursor, err)
	}
}

func TestRegistrationDrivesAutomaticReconciliationWithoutManualPass(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)

	workers.mu.Lock()
	ids := make([]common.WorkerRegistration, 0, 4)
	for _, w := range common.WorkerIDs {
		ids = append(ids, workers.identities[w])
	}
	workers.mu.Unlock()

	for _, id := range ids {
		if r, _ := httpJSON(t, env.ts, "POST", "/internal/workers/register", id); r.StatusCode != 200 {
			t.Fatalf("register status=%d", r.StatusCode)
		}
		hb := makeHeartbeat(id)
		hb.FreeBytes = 100
		if r, _ := httpJSON(t, env.ts, "POST", "/internal/workers/heartbeat", hb); r.StatusCode != 200 {
			t.Fatalf("heartbeat status=%d", r.StatusCode)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(mustEligible(t, env.app.Registry())) < 4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(mustEligible(t, env.app.Registry())) != 4 {
		t.Fatalf("eligible=%v, want 4", mustEligible(t, env.app.Registry()))
	}
	if r, _ := putObject(t, env.ts, []byte("hello"), nil); r.StatusCode != 201 {
		t.Fatalf("upload status=%d, want 201", r.StatusCode)
	}
}

func TestRepeatedLostPutRepliesLeaveHiddenTerminalCleanup(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	workers.mu.Lock()
	workers.lostPutReplies = 2
	workers.mu.Unlock()

	resp, _ := putObject(t, env.ts, []byte("hello"), nil)
	if resp.StatusCode != 503 {
		t.Fatalf("status=%d, want 503", resp.StatusCode)
	}
	workers.mu.Lock()
	if !reflect.DeepEqual(workers.puts[0], workers.puts[1]) {
		workers.mu.Unlock()
		t.Fatalf("puts differ")
	}
	oid := uuid.MustParse(workers.puts[0]["object_id"].(string))
	workers.mu.Unlock()

	st, _ := env.app.Store().ObjectState(oid)
	if st != "DELETING" && st != "DELETED" {
		t.Fatalf("state=%q", st)
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 404 {
		t.Fatalf("get status=%d, want 404", r.StatusCode)
	}
	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	if st, _ := env.app.Store().ObjectState(oid); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}
	if ops, _ := env.app.Store().PendingOperations(); len(ops) != 0 {
		t.Fatalf("pending ops=%v", ops)
	}
}

func TestCancelledUploadKeepsIntentAndFencedCleanup(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	var effectsMu sync.Mutex
	var effects []uuid.UUID
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cancelRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == "PUT" {
			resp, err := workers.RoundTrip(req)
			if err != nil {
				return resp, err
			}
			if resp.StatusCode != 200 {
				t.Fatalf("PUT status=%d", resp.StatusCode)
			}
			_ = resp.Body.Close()
			opID := req.Header.Get("X-Operation-ID")
			pending, _ := env.app.Store().PendingOperations()
			found := false
			for _, op := range pending {
				if op["operation_id"] == opID {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("expected pending operation %s", opID)
			}
			effectsMu.Lock()
			effects = append(effects, uuid.MustParse(req.Header.Get("X-Object-ID")))
			effectsMu.Unlock()
			cancel()
			return nil, context.Canceled
		}
		return workers.RoundTrip(req)
	})

	origClient := env.app.Transfers().HTTPClient()
	env.app.Transfers().SetHTTPClient(controller.NewWorkerHTTPClient(env.app.Config(), cancelRT))
	_, err := env.app.Transfers().Upload(ctx, bytes.NewReader([]byte("hello")), "x", "", nil)
	env.app.Transfers().SetHTTPClient(origClient)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got err=%v, want context.Canceled", err)
	}
	effectsMu.Lock()
	oid := effects[0]
	effectsMu.Unlock()

	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 404 {
		t.Fatalf("get status=%d, want 404", r.StatusCode)
	}
	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	if st, _ := env.app.Store().ObjectState(oid); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}
	if pc, _ := env.app.Store().PendingCleanup(); len(pc) != 0 {
		t.Fatalf("pending cleanup=%v", pc)
	}
}
