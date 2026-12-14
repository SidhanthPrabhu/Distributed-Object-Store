package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

var testData = func() []byte {
	b := make([]byte, 258)
	for i := 0; i < 256; i++ {
		b[i] = byte(i)
	}
	b[256] = 0x00
	b[257] = 0xff
	return b
}()

func testPutHeaders(data []byte) common.ChunkPutHeaders {
	sum := sha256.Sum256(data)
	return common.ChunkPutHeaders{
		MutationHeaders: common.MutationHeaders{
			ObjectID:        uuid.New(),
			Generation:      uuid.New(),
			OperationID:     uuid.New(),
			ControllerEpoch: 1,
			OperationSeq:    1,
		},
		SHA256:      hex.EncodeToString(sum[:]),
		LengthBytes: int64(len(data)),
	}
}

func testReadHeaders(put common.ChunkPutHeaders) common.ChunkReadHeaders {
	return common.ChunkReadHeaders{
		Generation:  put.Generation,
		SHA256:      put.SHA256,
		LengthBytes: put.LengthBytes,
	}
}

func testNextMutation(put common.ChunkPutHeaders, sequence int64) common.MutationHeaders {
	return common.MutationHeaders{
		ObjectID:        put.ObjectID,
		Generation:      put.Generation,
		OperationID:     uuid.New(),
		ControllerEpoch: put.ControllerEpoch,
		OperationSeq:    sequence,
	}
}

func testLaterPut(put common.ChunkPutHeaders, sequence int64) common.ChunkPutHeaders {
	put.OperationID = uuid.New()
	put.OperationSeq = sequence
	return put
}

func testTombstoneRequest(put common.ChunkPutHeaders, sequence int64) common.TombstoneRequest {
	return common.TombstoneRequest{
		Generation:      put.Generation,
		OperationID:     uuid.New(),
		ControllerEpoch: put.ControllerEpoch,
		OperationSeq:    sequence,
	}
}

func testConfig(t *testing.T) WorkerConfig {
	t.Helper()
	return DefaultWorkerConfig("worker2", filepath.Join(t.TempDir(), "worker2"))
}

func testStore(t *testing.T) (WorkerConfig, *ChunkStore) {
	t.Helper()
	cfg := testConfig(t)
	st, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatalf("NewChunkStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return cfg, st
}

func doRequest(t *testing.T, client *http.Client, method, url string, body []byte, headers http.Header) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return resp, respBody
}

func headerFromMap(m map[string]string) http.Header {
	h := make(http.Header, len(m))
	for k, v := range m {
		h.Set(k, v)
	}
	return h
}

func decodeErrorCode(t *testing.T, body []byte) string {
	t.Helper()
	var env common.ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode ErrorEnvelope (%s): %v", string(body), err)
	}
	return env.Error.Code
}

func assertAPIErrorCode(t *testing.T, err error, code string) {
	t.Helper()
	api, ok := common.AsAPIError(err)
	if !ok {
		t.Fatalf("expected *common.APIError, got %T (%v)", err, err)
	}
	if api.Code != code {
		t.Fatalf("expected error code %q, got %q (%s)", code, api.Code, api.Message)
	}
}

func assertAPIErrorContains(t *testing.T, err error, substr string) {
	t.Helper()
	api, ok := common.AsAPIError(err)
	if !ok {
		t.Fatalf("expected *common.APIError, got %T (%v)", err, err)
	}
	if !strings.Contains(api.Message, substr) {
		t.Fatalf("expected error message containing %q, got %q", substr, api.Message)
	}
}

func TestConfigAndEnvValidation(t *testing.T) {
	t.Setenv("OBJECT_STORE_WORKER_ID", "worker3")
	dir := filepath.Join(t.TempDir(), "w3")
	t.Setenv("OBJECT_STORE_WORKER_DATA_DIR", dir)
	t.Setenv("OBJECT_STORE_CHUNK_SIZE_BYTES", "2048")
	t.Setenv("OBJECT_STORE_CONTROLLER_URL", "http://CONTROLLER:8000/")
	t.Setenv("OBJECT_STORE_SCAN_INTERVAL_SECONDS", "0.5")

	cfg, err := WorkerConfigFromEnv()
	if err != nil {
		t.Fatalf("WorkerConfigFromEnv: %v", err)
	}
	if cfg.WorkerID != "worker3" || cfg.DataDir != dir || cfg.ChunkSizeBytes != 2048 ||
		cfg.ControllerURL != "http://controller:8000" || cfg.ScanIntervalSeconds != 0.5 {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	badURL := cfg
	badURL.ControllerURL = "http://user:pass@controller:8000"
	if err := badURL.Validate(); err == nil {
		t.Fatal("expected error for controller URL with credentials")
	}
	badPath := cfg
	badPath.ControllerURL = "http://controller:8000/api"
	if err := badPath.Validate(); err == nil {
		t.Fatal("expected error for controller URL with non-root path")
	}
	badID := cfg
	badID.WorkerID = "worker5"
	if err := badID.Validate(); err == nil {
		t.Fatal("expected error for invalid worker ID")
	}
}

func TestWireRoundTripAndRestart(t *testing.T) {
	cfg := testConfig(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)
	path := "/internal/chunks/" + chunkID.String()
	binary := headerFromMap(put.ToHeaders())
	binary.Set("Content-Type", "application/octet-stream")
	expected := testReadHeaders(put)

	app1, err := NewApp(cfg)
	if err != nil {
		t.Fatalf("NewApp 1: %v", err)
	}
	srv1 := httptest.NewServer(app1.Handler())
	client := srv1.Client()

	resp, _ := doRequest(t, client, http.MethodGet, srv1.URL+"/health/live", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("live status: %d", resp.StatusCode)
	}
	resp, _ = doRequest(t, client, http.MethodGet, srv1.URL+"/health/ready", nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("ready status: %d", resp.StatusCode)
	}

	resp, putBody1 := doRequest(t, client, http.MethodPut, srv1.URL+path, testData, binary)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put status: %d (%s)", resp.StatusCode, string(putBody1))
	}
	var first common.ChunkReceipt
	if err := common.DecodeModel(putBody1, &first); err != nil {
		t.Fatalf("decode first receipt: %v", err)
	}
	if first.ObjectID != put.ObjectID || first.Generation != put.Generation ||
		first.OperationID != put.OperationID || first.ControllerEpoch != put.ControllerEpoch ||
		first.OperationSeq != put.OperationSeq || first.SHA256 != put.SHA256 ||
		first.LengthBytes != put.LengthBytes {
		t.Fatalf("receipt mismatch with put headers: %+v vs %+v", first, put)
	}
	if first.ChunkID != chunkID || first.WorkerID != "worker2" || !first.Durable {
		t.Fatalf("unexpected receipt metadata: %+v", first)
	}

	resp, putBody2 := doRequest(t, client, http.MethodPut, srv1.URL+path, testData, binary)
	if resp.StatusCode != http.StatusOK || !bytes.Equal(putBody1, putBody2) {
		t.Fatalf("idempotent put retry mismatch: %s vs %s", string(putBody1), string(putBody2))
	}

	srv1.Close()
	if err := app1.Close(); err != nil {
		t.Fatalf("app1.Close: %v", err)
	}

	app2, err := NewApp(cfg)
	if err != nil {
		t.Fatalf("NewApp 2: %v", err)
	}
	defer app2.Close()
	srv2 := httptest.NewServer(app2.Handler())
	defer srv2.Close()
	client2 := srv2.Client()

	resp, getBody := doRequest(t, client2, http.MethodGet, srv2.URL+path, nil, headerFromMap(expected.ToHeaders()))
	if resp.StatusCode != http.StatusOK || !bytes.Equal(getBody, testData) {
		t.Fatalf("get mismatch: status=%d len=%d", resp.StatusCode, len(getBody))
	}
	if resp.Header.Get("Content-Type") != "application/octet-stream" ||
		resp.Header.Get("X-Chunk-SHA256") != put.SHA256 ||
		resp.Header.Get("X-Chunk-Length") != "258" {
		t.Fatalf("unexpected get headers: %+v", resp.Header)
	}

	resp, _ = doRequest(t, client2, http.MethodGet, srv2.URL+"/internal/workers/worker1/chunks", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("wrong worker inventory status: %d", resp.StatusCode)
	}

	resp, invBody := doRequest(t, client2, http.MethodGet, srv2.URL+"/internal/workers/worker2/chunks", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("inventory status: %d", resp.StatusCode)
	}
	var inv common.WorkerInventory
	if err := common.DecodeModel(invBody, &inv); err != nil {
		t.Fatalf("decode inventory: %v", err)
	}
	if inv.StorageID != first.StorageID || inv.BootID == first.BootID || len(inv.Chunks) != 1 {
		t.Fatalf("unexpected inventory: %+v", inv)
	}
	pl := inv.Chunks[0]
	if pl.ChunkID != chunkID || pl.State != "valid" || pl.ExpectedSHA256 != put.SHA256 || pl.LastVerifiedAt == nil {
		t.Fatalf("unexpected placement: %+v", pl)
	}

	deletion := headerFromMap(testNextMutation(put, 2).ToHeaders())
	for i := 0; i < 2; i++ {
		resp, delBody := doRequest(t, client2, http.MethodDelete, srv2.URL+path, nil, deletion)
		if resp.StatusCode != http.StatusNoContent || len(delBody) != 0 {
			t.Fatalf("delete %d failed: status=%d body=%q", i, resp.StatusCode, string(delBody))
		}
	}

	resp, errBody := doRequest(t, client2, http.MethodGet, srv2.URL+path, nil, headerFromMap(expected.ToHeaders()))
	if resp.StatusCode != http.StatusNotFound || decodeErrorCode(t, errBody) != "chunk_missing" {
		t.Fatalf("expected chunk_missing after delete, got %d %s", resp.StatusCode, string(errBody))
	}

	resp, invAfterBody := doRequest(t, client2, http.MethodGet, srv2.URL+"/internal/workers/worker2/chunks", nil, nil)
	var invAfter common.WorkerInventory
	if err := common.DecodeModel(invAfterBody, &invAfter); err != nil {
		t.Fatalf("decode inventory after delete: %v", err)
	}
	if len(invAfter.Chunks) != 0 {
		t.Fatalf("expected empty chunks after delete, got %+v", invAfter.Chunks)
	}

	// Verify logs endpoint returns structured worker logs.
	resp, logsBody := doRequest(t, client2, http.MethodGet, srv2.URL+"/internal/workers/worker2/logs?limit=50", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("logs status: %d (%s)", resp.StatusCode, string(logsBody))
	}
	var logsResp struct {
		WorkerID string           `json:"worker_id"`
		Count    int              `json:"count"`
		Logs     []map[string]any `json:"logs"`
	}
	if err := json.Unmarshal(logsBody, &logsResp); err != nil {
		t.Fatalf("decode logs: %v", err)
	}
	if logsResp.WorkerID != "worker2" || logsResp.Count == 0 || logsResp.Count != len(logsResp.Logs) {
		t.Fatalf("unexpected logs response: %+v", logsResp)
	}
}

func TestInvalidWritesLeaveNoPlacement(t *testing.T) {
	cfg := testConfig(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)
	path := "/internal/chunks/" + chunkID.String()

	cloneHeaders := func() http.Header {
		h := headerFromMap(put.ToHeaders())
		h.Set("Content-Type", "application/octet-stream")
		return h
	}

	tooShort := testData[:len(testData)-1]
	tooLong := append(append([]byte(nil), testData...), 'x')
	wrongBytes := bytes.Repeat([]byte{'z'}, len(testData))

	hExceed := cloneHeaders()
	hExceed.Set("X-Chunk-Length", "1000001")

	hFloat := cloneHeaders()
	hFloat.Set("X-Chunk-Length", "1.0")

	hEmptyObj := cloneHeaders()
	hEmptyObj.Set("X-Object-ID", "")

	hTextPlain := cloneHeaders()
	hTextPlain.Set("Content-Type", "text/plain")

	hDuplicate := cloneHeaders()
	hDuplicate.Add("X-Chunk-Length", "258")

	cases := []struct {
		name    string
		body    []byte
		headers http.Header
		code    string
	}{
		{"short", tooShort, cloneHeaders(), "invalid_chunk_length"},
		{"long", tooLong, cloneHeaders(), "invalid_chunk_length"},
		{"checksum", wrongBytes, cloneHeaders(), "invalid_chunk_checksum"},
		{"exceeds_max", testData, hExceed, "invalid_chunk_length"},
		{"float_len", testData, hFloat, "invalid_request"},
		{"empty_obj", testData, hEmptyObj, "invalid_request"},
		{"text_plain", testData, hTextPlain, "invalid_request"},
		{"duplicate_hdr", testData, hDuplicate, "invalid_request"},
	}

	app, err := NewApp(cfg)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	defer app.Close()
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	client := srv.Client()

	for _, tc := range cases {
		resp, body := doRequest(t, client, http.MethodPut, srv.URL+path, tc.body, tc.headers)
		if resp.StatusCode != http.StatusBadRequest || decodeErrorCode(t, body) != tc.code {
			t.Fatalf("%s: expected 400 %s, got %d %s", tc.name, tc.code, resp.StatusCode, string(body))
		}
	}

	resp, _ := doRequest(t, client, http.MethodPut, srv.URL+"/internal/chunks/invalid-id", testData, cloneHeaders())
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid chunk id, got %d", resp.StatusCode)
	}

	resp, invBody := doRequest(t, client, http.MethodGet, srv.URL+"/internal/workers/worker2/chunks", nil, nil)
	var inv common.WorkerInventory
	_ = common.DecodeModel(invBody, &inv)
	if len(inv.Chunks) != 0 {
		t.Fatalf("expected empty inventory, got %+v", inv.Chunks)
	}
	entries, err := os.ReadDir(filepath.Join(cfg.DataDir, "chunks"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty chunks dir, err=%v entries=%v", err, entries)
	}

	resp, _ = doRequest(t, client, http.MethodPut, srv.URL+path, testData, cloneHeaders())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected valid put to succeed, got %d", resp.StatusCode)
	}
	badRetry, _ := doRequest(t, client, http.MethodPut, srv.URL+path, make([]byte, len(testData)), cloneHeaders())
	if badRetry.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected bad retry 400, got %d", badRetry.StatusCode)
	}
	resp, got := doRequest(t, client, http.MethodGet, srv.URL+path, nil, headerFromMap(testReadHeaders(put).ToHeaders()))
	if resp.StatusCode != http.StatusOK || !bytes.Equal(got, testData) {
		t.Fatalf("expected original data preserved, got %d", resp.StatusCode)
	}
}

func TestCheckedReadsAndNewRepair(t *testing.T) {
	cases := []struct {
		damage string
		code   string
	}{
		{"missing", "chunk_missing"},
		{"truncated", "chunk_corrupt"},
		{"bit_flip", "chunk_corrupt"},
	}

	for _, tc := range cases {
		t.Run(tc.damage, func(t *testing.T) {
			cfg, store := testStore(t)
			chunkID := uuid.New()
			put := testPutHeaders(testData)
			expected := testReadHeaders(put)
			if _, err := store.Put(chunkID, put, testData); err != nil {
				t.Fatalf("Put: %v", err)
			}
			path := filepath.Join(cfg.DataDir, "chunks", chunkID.String()+".bin")
			switch tc.damage {
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "truncated":
				if err := os.WriteFile(path, testData[:len(testData)-1], 0o644); err != nil {
					t.Fatal(err)
				}
			case "bit_flip":
				flipped := append([]byte(nil), testData...)
				flipped[0] ^= 1
				if err := os.WriteFile(path, flipped, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			_, err := store.Get(chunkID, expected)
			assertAPIErrorCode(t, err, tc.code)

			if _, err := store.Put(chunkID, put, testData); err == nil {
				t.Fatal("expected replay Put on damaged chunk to fail")
			}

			inv, err := store.Inventory()
			if err != nil {
				t.Fatal(err)
			}
			wantState := "corrupt"
			if tc.damage == "missing" {
				wantState = "missing"
			}
			if inv.Chunks[0].State != wantState || inv.Chunks[0].ExpectedSHA256 != put.SHA256 {
				t.Fatalf("unexpected inventory chunk: %+v", inv.Chunks[0])
			}

			repair := testLaterPut(put, 2)
			receipt, err := store.Put(chunkID, repair, testData)
			if err != nil || !receipt.Durable {
				t.Fatalf("repair Put failed: %v", err)
			}
			got, err := store.Get(chunkID, expected)
			if err != nil || !bytes.Equal(got, testData) {
				t.Fatalf("Get after repair failed: %v", err)
			}

			badGen := expected
			badGen.Generation = uuid.New()
			_, err = store.Get(chunkID, badGen)
			assertAPIErrorContains(t, err, "Read expectations")

			other := make([]byte, len(testData))
			for i := range testData {
				other[i] = testData[len(testData)-1-i]
			}
			sum := sha256.Sum256(other)
			conflict := testLaterPut(put, 3)
			conflict.SHA256 = hex.EncodeToString(sum[:])
			_, err = store.Put(chunkID, conflict, other)
			assertAPIErrorCode(t, err, "identity_conflict")
		})
	}
}

func TestRetirementAndEpochFencesSurviveRestart(t *testing.T) {
	cfg := testConfig(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)
	del := testNextMutation(put, 3)

	store, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(chunkID, del); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()

	store, err = NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.Delete(chunkID, del); err != nil {
		t.Fatal(err)
	}
	_, err = store.Put(chunkID, put, testData)
	assertAPIErrorContains(t, err, "superseded")

	newPut := testLaterPut(put, 4)
	newPut.ControllerEpoch = 2
	if _, err := store.Put(chunkID, newPut, testData); err != nil {
		t.Fatal(err)
	}

	_, err = store.Put(uuid.New(), put, testData)
	assertAPIErrorContains(t, err, "epoch has been superseded")

	delEpoch2 := del
	delEpoch2.ControllerEpoch = 2
	err = store.Delete(chunkID, delEpoch2)
	assertAPIErrorContains(t, err, "Placement mutation has been superseded")

	got, err := store.Get(chunkID, testReadHeaders(put))
	if err != nil || !bytes.Equal(got, testData) {
		t.Fatalf("Get failed: %v", err)
	}
}

func TestSequencesOnDistinctChunksCanArriveOutOfOrder(t *testing.T) {
	_, store := testStore(t)
	first, second := uuid.New(), uuid.New()
	put := testPutHeaders(testData)
	high := testLaterPut(put, 4)

	if _, err := store.Put(first, high, testData); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(second, put, testData); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(first, testLaterPut(put, 5), testData); err != nil {
		t.Fatal(err)
	}

	reused := put
	reused.OperationID = high.OperationID
	reused.OperationSeq = 6
	_, err := store.Put(uuid.New(), reused, testData)
	assertAPIErrorCode(t, err, "operation_conflict")
}

func TestConcurrentRetriesShareOnePlacement(t *testing.T) {
	_, store := testStore(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)

	const n = 8
	receipts := make([]common.ChunkReceipt, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			receipts[idx], errs[idx] = store.Put(chunkID, put, testData)
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d error: %v", i, errs[i])
		}
		if receipts[i] != receipts[0] {
			t.Fatalf("receipt %d mismatch: %+v vs %+v", i, receipts[i], receipts[0])
		}
	}
	inv, err := store.Inventory()
	if err != nil || len(inv.Chunks) != 1 {
		t.Fatalf("expected 1 chunk in inventory, err=%v chunks=%d", err, len(inv.Chunks))
	}
}

func simulatedInterrupt() error {
	return errors.New("simulated interruption")
}

func TestInterruptedPutRecovery(t *testing.T) {
	cases := []struct {
		method      string
		recoverable bool
	}{
		{"begin", false},
		{"publish", true},
		{"setState", true},
	}

	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			cfg := testConfig(t)
			chunkID := uuid.New()
			put := testPutHeaders(testData)

			store, err := NewChunkStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.method {
			case "begin":
				store.beginFn = func(string, common.MutationHeaders, string, *int64, *string) error {
					return simulatedInterrupt()
				}
			case "publish":
				store.publishFn = func(string) error { return simulatedInterrupt() }
			case "setState":
				store.setStateFn = func(string, string) error { return simulatedInterrupt() }
			}
			_, err = store.Put(chunkID, put, testData)
			api, ok := common.AsAPIError(err)
			if !ok || api.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 APIError, got %v", err)
			}
			_ = store.Close()

			recovered, err := NewChunkStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer recovered.Close()

			stages, err := filepath.Glob(filepath.Join(cfg.DataDir, "chunks", "*.stage"))
			if err != nil || len(stages) != 0 {
				t.Fatalf("expected no stage files, err=%v stages=%v", err, stages)
			}
			if tc.recoverable {
				got, err := recovered.Get(chunkID, testReadHeaders(put))
				if err != nil || !bytes.Equal(got, testData) {
					t.Fatalf("expected recovered chunk data, err=%v", err)
				}
			} else {
				inv, err := recovered.Inventory()
				if err != nil || len(inv.Chunks) != 0 {
					t.Fatalf("expected empty inventory, err=%v inv=%+v", err, inv)
				}
			}
			receipt, err := recovered.Put(chunkID, put, testData)
			if err != nil || !receipt.Durable {
				t.Fatalf("Put after recovery failed: %v", err)
			}
		})
	}
}

func TestPendingPutWithDamagedStageWaitsForValidRetry(t *testing.T) {
	cfg := testConfig(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)

	store, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	store.publishFn = func(string) error { return simulatedInterrupt() }
	if _, err := store.Put(chunkID, put, testData); err == nil {
		t.Fatal("expected error from interrupted publish")
	}
	stageFile := filepath.Join(cfg.DataDir, "chunks", chunkID.String()+".stage")
	if err := os.WriteFile(stageFile, make([]byte, len(testData)), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()

	recovered, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	inv, err := recovered.Inventory()
	if err != nil || len(inv.Chunks) != 1 || inv.Chunks[0].State != "suspect" {
		t.Fatalf("expected suspect placement, err=%v inv=%+v", err, inv)
	}
	_, err = recovered.Get(chunkID, testReadHeaders(put))
	assertAPIErrorContains(t, err, "publication is incomplete")

	receipt, err := recovered.Put(chunkID, put, testData)
	if err != nil || !receipt.Durable {
		t.Fatalf("retry Put failed: %v", err)
	}
	got, err := recovered.Get(chunkID, testReadHeaders(put))
	if err != nil || !bytes.Equal(got, testData) {
		t.Fatalf("Get failed: %v", err)
	}
}

func TestInterruptedDeleteIsReconciled(t *testing.T) {
	cfg := testConfig(t)
	chunkID := uuid.New()
	put := testPutHeaders(testData)
	del := testNextMutation(put, 2)

	store, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(chunkID, put, testData); err != nil {
		t.Fatal(err)
	}
	store.retireFn = func(string) error { return simulatedInterrupt() }
	if err := store.Delete(chunkID, del); err == nil {
		t.Fatal("expected Delete error")
	}
	inv, err := store.Inventory()
	if err != nil || len(inv.Chunks) != 0 {
		t.Fatalf("expected empty inventory, err=%v inv=%+v", err, inv)
	}
	_, err = store.Get(chunkID, testReadHeaders(put))
	assertAPIErrorContains(t, err, "not stored")
	_ = store.Close()

	recovered, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()

	entries, err := os.ReadDir(filepath.Join(cfg.DataDir, "chunks"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty chunks dir, err=%v entries=%v", err, entries)
	}
	if err := recovered.Delete(chunkID, del); err != nil {
		t.Fatalf("recovered Delete failed: %v", err)
	}
	_, err = recovered.Put(chunkID, put, testData)
	assertAPIErrorContains(t, err, "superseded")
}

func TestTombstoneRouteRemovesOnlyTargetGeneration(t *testing.T) {
	cfg := testConfig(t)
	put := testPutHeaders(testData)
	other := testLaterPut(put, 3)
	other.Generation = uuid.New()
	targets := []uuid.UUID{uuid.New(), uuid.New()}
	survivor := uuid.New()
	tombstone := testTombstoneRequest(put, 4)

	app, err := NewApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	client := srv.Client()

	pairs := []struct {
		cid uuid.UUID
		hdr common.ChunkPutHeaders
	}{
		{targets[0], put},
		{targets[1], testLaterPut(put, 2)},
		{survivor, other},
	}
	for _, pair := range pairs {
		hdr := headerFromMap(pair.hdr.ToHeaders())
		hdr.Set("Content-Type", "application/octet-stream")
		resp, body := doRequest(t, client, http.MethodPut, srv.URL+"/internal/chunks/"+pair.cid.String(), testData, hdr)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("put failed: %d %s", resp.StatusCode, string(body))
		}
	}

	route := srv.URL + "/internal/objects/" + put.ObjectID.String() + "/tombstone"
	tombJSON, _ := json.Marshal(tombstone)
	tombHdr := http.Header{"Content-Type": []string{"application/json"}}
	resp, tombBody1 := doRequest(t, client, http.MethodPost, route, tombJSON, tombHdr)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tombstone status: %d %s", resp.StatusCode, string(tombBody1))
	}
	var receipt common.TombstoneReceipt
	if err := common.DecodeModel(tombBody1, &receipt); err != nil {
		t.Fatalf("decode tombstone receipt: %v", err)
	}
	if !receipt.CleanupComplete || receipt.ObjectID != put.ObjectID ||
		receipt.OperationID != tombstone.OperationID || receipt.WorkerID != cfg.WorkerID {
		t.Fatalf("unexpected tombstone receipt: %+v", receipt)
	}

	resp, tombBody2 := doRequest(t, client, http.MethodPost, route, tombJSON, tombHdr)
	if resp.StatusCode != http.StatusOK || !bytes.Equal(tombBody1, tombBody2) {
		t.Fatalf("idempotent tombstone mismatch: %s vs %s", string(tombBody1), string(tombBody2))
	}

	for _, cid := range targets {
		resp, _ := doRequest(t, client, http.MethodGet, srv.URL+"/internal/chunks/"+cid.String(), nil, headerFromMap(testReadHeaders(put).ToHeaders()))
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("expected 404 for tombstoned chunk %s, got %d", cid, resp.StatusCode)
		}
	}

	resp, invBody := doRequest(t, client, http.MethodGet, srv.URL+"/internal/workers/worker2/chunks", nil, nil)
	var inv common.WorkerInventory
	_ = common.DecodeModel(invBody, &inv)
	if len(inv.Chunks) != 1 || inv.Chunks[0].ChunkID != survivor {
		t.Fatalf("expected only survivor in inventory, got %+v", inv.Chunks)
	}

	entries, err := os.ReadDir(filepath.Join(cfg.DataDir, "chunks"))
	if err != nil || len(entries) != 1 || entries[0].Name() != survivor.String()+".bin" {
		t.Fatalf("unexpected chunks dir contents: err=%v entries=%v", err, entries)
	}

	late := testLaterPut(put, 5)
	lateHdr := headerFromMap(late.ToHeaders())
	lateHdr.Set("Content-Type", "application/octet-stream")
	resp, lateBody := doRequest(t, client, http.MethodPut, srv.URL+"/internal/chunks/"+uuid.New().String(), testData, lateHdr)
	if resp.StatusCode != http.StatusConflict || decodeErrorCode(t, lateBody) != "object_tombstoned" {
		t.Fatalf("expected 409 object_tombstoned, got %d %s", resp.StatusCode, string(lateBody))
	}
}

func TestTombstoneForAbsentObjectAndOldControllerEpoch(t *testing.T) {
	cfg := testConfig(t)
	put := testPutHeaders(testData)
	tombstone := testTombstoneRequest(put, 2)

	store, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	identity := store.Identity()
	if err := store.ObserveControllerEpoch(2); err != nil {
		t.Fatal(err)
	}
	receipt, err := store.Tombstone(put.ObjectID, tombstone)
	if err != nil || !receipt.CleanupComplete {
		t.Fatalf("Tombstone failed: %v", err)
	}
	_, err = store.Tombstone(uuid.New(), tombstone)
	assertAPIErrorContains(t, err, "Tombstone identity")
	_ = store.Close()

	restarted, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()

	receipt2, err := restarted.Tombstone(put.ObjectID, tombstone)
	if err != nil {
		t.Fatal(err)
	}
	if receipt2.StorageID != identity.StorageID || receipt2.BootID == identity.BootID {
		t.Fatalf("unexpected identity on restart: %+v vs %+v", receipt2, identity)
	}
	_, err = restarted.Put(uuid.New(), testPutHeaders(testData), testData)
	assertAPIErrorContains(t, err, "Controller epoch has been superseded")

	late := testLaterPut(put, 3)
	late.ControllerEpoch = 3
	_, err = restarted.Put(uuid.New(), late, testData)
	assertAPIErrorCode(t, err, "object_tombstoned")
}

func TestMutationIdentityIsSharedBetweenChunksAndTombstones(t *testing.T) {
	_, store := testStore(t)
	put := testPutHeaders(testData)
	if _, err := store.Put(uuid.New(), put, testData); err != nil {
		t.Fatal(err)
	}
	_, err := store.Tombstone(put.ObjectID, testTombstoneRequest(put, 1))
	assertAPIErrorContains(t, err, "Mutation identity")

	tombstone := testTombstoneRequest(put, 2)
	if _, err := store.Tombstone(put.ObjectID, tombstone); err != nil {
		t.Fatal(err)
	}
	another := testPutHeaders(testData)
	another.OperationSeq = 2
	_, err = store.Put(uuid.New(), another, testData)
	assertAPIErrorContains(t, err, "Mutation identity")
}

func TestControllerCanReissueTombstoneInNewEpoch(t *testing.T) {
	_, store := testStore(t)
	put := testPutHeaders(testData)
	original := testTombstoneRequest(put, 2)
	first, err := store.Tombstone(put.ObjectID, original)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ObserveControllerEpoch(2); err != nil {
		t.Fatal(err)
	}
	_, err = store.Tombstone(put.ObjectID, testTombstoneRequest(put, 3))
	assertAPIErrorContains(t, err, "must advance the epoch and sequence")

	current := testTombstoneRequest(put, 4)
	current.ControllerEpoch = 2
	refreshed, err := store.Tombstone(put.ObjectID, current)
	if err != nil {
		t.Fatal(err)
	}
	if !refreshed.CleanupComplete || refreshed.OperationID != current.OperationID ||
		refreshed.ControllerEpoch != 2 || refreshed.OperationSeq != 4 {
		t.Fatalf("unexpected refreshed tombstone: %+v", refreshed)
	}
	if replay, err := store.Tombstone(put.ObjectID, current); err != nil || replay != refreshed {
		t.Fatalf("replay current mismatch: %+v vs %+v (err=%v)", replay, refreshed, err)
	}
	if replayOrig, err := store.Tombstone(put.ObjectID, original); err != nil || replayOrig != first {
		t.Fatalf("replay original mismatch: %+v vs %+v (err=%v)", replayOrig, first, err)
	}

	reused := testPutHeaders(testData)
	reused.OperationSeq = 2
	reused.ControllerEpoch = 2
	_, err = store.Put(uuid.New(), reused, testData)
	assertAPIErrorContains(t, err, "Mutation identity")

	late := testLaterPut(put, 5)
	late.ControllerEpoch = 2
	_, err = store.Put(uuid.New(), late, testData)
	assertAPIErrorContains(t, err, "has been deleted")
}

func TestInterruptedTombstoneHidesChunksAndRecoversPendingFiles(t *testing.T) {
	cfg := testConfig(t)
	put := testPutHeaders(testData)
	first, staged := uuid.New(), uuid.New()
	tombstone := testTombstoneRequest(put, 3)

	store, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(first, put, testData); err != nil {
		t.Fatal(err)
	}

	origPublish := store.publishFn
	store.publishFn = func(string) error { return simulatedInterrupt() }
	if _, err := store.Put(staged, testLaterPut(put, 2), testData); err == nil {
		t.Fatal("expected Put error during interrupted publish")
	}
	store.publishFn = origPublish

	chunksDir := filepath.Join(cfg.DataDir, "chunks")
	if _, err := os.Stat(filepath.Join(chunksDir, staged.String()+".stage")); err != nil {
		t.Fatalf("expected staged file to exist: %v", err)
	}

	store.removeFilesFn = func(string) error { return simulatedInterrupt() }
	_, err = store.Tombstone(put.ObjectID, tombstone)
	api, ok := common.AsAPIError(err)
	if !ok || api.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 APIError, got %v", err)
	}

	inv, err := store.Inventory()
	if err != nil || len(inv.Chunks) != 0 {
		t.Fatalf("expected empty inventory, err=%v inv=%+v", err, inv)
	}
	for _, cid := range []uuid.UUID{first, staged} {
		_, err := store.Get(cid, testReadHeaders(put))
		assertAPIErrorCode(t, err, "chunk_missing")
	}
	_ = store.Close()

	restarted, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()

	entries, err := os.ReadDir(chunksDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty chunks dir, err=%v entries=%v", err, entries)
	}
	receipt, err := restarted.Tombstone(put.ObjectID, tombstone)
	if err != nil || !receipt.CleanupComplete {
		t.Fatalf("restarted Tombstone failed: %v", err)
	}
	_, err = restarted.Put(staged, testLaterPut(put, 4), testData)
	assertAPIErrorContains(t, err, "has been deleted")
}
