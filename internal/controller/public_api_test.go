package controller_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

func assertErrorEnvelope(t *testing.T, resp *http.Response, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	if resp.StatusCode != wantStatus {
		t.Fatalf("status=%d body=%s, want %d", resp.StatusCode, body, wantStatus)
	}
	m := decodeMap(t, body)
	if len(m) != 1 || m["error"] == nil {
		t.Fatalf("unexpected envelope: %s", body)
	}
	detail, ok := m["error"].(map[string]any)
	if !ok || len(detail) != 3 {
		t.Fatalf("unexpected error detail: %s", body)
	}
	code, _ := detail["code"].(string)
	msg, _ := detail["message"].(string)
	reqID, _ := detail["request_id"].(string)
	if code != wantCode || msg == "" {
		t.Fatalf("code=%q msg=%q, want code=%q", code, msg, wantCode)
	}
	parsedID, err := uuid.Parse(reqID)
	if err != nil || parsedID.String() != resp.Header.Get("X-Request-ID") {
		t.Fatalf("request_id=%q header=%q err=%v", reqID, resp.Header.Get("X-Request-ID"), err)
	}
}

func finishDeletion(t *testing.T, env *testEnv, oid string) {
	t.Helper()
	resp, body := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
	if resp.StatusCode != 204 && resp.StatusCode != 404 {
		t.Fatalf("finishDeletion status=%d body=%s", resp.StatusCode, body)
	}
	if st, _ := env.app.Store().ObjectState(uuid.MustParse(oid)); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}
	if resp.StatusCode == 204 && len(body) != 0 {
		t.Fatalf("expected empty 204 body, got %q", body)
	}
}

func TestCompleteMetadataPatchIsLocalAndContentImmutable(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", []byte{}},
		{"binary", bytes.Repeat([]byte{0x00, 0xff, 'b', 'i', 'n', 'a', 'r', 'y'}, 3)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, func(c *common.ControllerConfig) { c.ChunkSizeBytes = 4 })
			registerAll(t, env, false, 100_000_000)

			_, origBody := putObject(t, env.ts, tc.data, map[string]any{
				"keep":   []any{1, true, nil},
				"nested": map[string]any{"old": 1},
			})
			original := decodeMap(t, origBody)
			oid := original["object_id"].(string)
			url := "/api/v1/objects/" + oid

			beforeResp, beforeBody := httpJSON(t, env.ts, "GET", url+"/metadata", nil)
			if beforeResp.StatusCode != 200 || !reflect.DeepEqual(decodeMap(t, beforeBody), original) {
				t.Fatalf("before status=%d body=%s", beforeResp.StatusCode, beforeBody)
			}
			var validated common.ObjectMetadata
			if err := json.Unmarshal(beforeBody, &validated); err != nil {
				t.Fatalf("validate ObjectMetadata: %v", err)
			}

			workers.mu.Lock()
			callsBefore := append([][3]string(nil), workers.calls...)
			workers.mu.Unlock()

			changes := map[string]any{
				"nested":     map[string]any{"new": []any{false, map[string]any{"float": 1.25}}},
				"null":       nil,
				"checksum":   "custom only",
				"size_bytes": 999,
				"generation": "custom",
			}
			patchResp, patchBody := httpJSON(t, env.ts, "PATCH", url+"/metadata", changes)
			if patchResp.StatusCode != 200 {
				t.Fatalf("patch status=%d body=%s", patchResp.StatusCode, patchBody)
			}
			updated := decodeMap(t, patchBody)
			if updated["metadata_revision"].(json.Number).String() != "2" {
				t.Fatalf("rev=%v, want 2", updated["metadata_revision"])
			}
			if updated["modified_at"].(string) <= original["modified_at"].(string) {
				t.Fatalf("modified_at did not advance: %v <= %v", updated["modified_at"], original["modified_at"])
			}
			for k, v := range original {
				if k == "custom_metadata" || k == "metadata_revision" || k == "modified_at" {
					continue
				}
				if !reflect.DeepEqual(updated[k], v) {
					t.Fatalf("field %s changed: %v != %v", k, updated[k], v)
				}
			}

			workers.mu.Lock()
			callsAfter := append([][3]string(nil), workers.calls...)
			workers.mu.Unlock()
			if !reflect.DeepEqual(callsAfter, callsBefore) {
				t.Fatalf("unexpected worker calls during PATCH")
			}

			_, dlBody := httpJSON(t, env.ts, "GET", url, nil)
			if !bytes.Equal(dlBody, tc.data) {
				t.Fatalf("content changed")
			}

			_, emptyPatchBody := httpJSON(t, env.ts, "PATCH", url+"/metadata", map[string]any{})
			emptyPatch := decodeMap(t, emptyPatchBody)
			if emptyPatch["metadata_revision"].(json.Number).String() != "3" ||
				!reflect.DeepEqual(emptyPatch["custom_metadata"], updated["custom_metadata"]) {
				t.Fatalf("emptyPatch=%v", emptyPatch)
			}
		})
	}
}

func TestConcurrentPatchMergesDoNotLoseKeysOrRevisions(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	oid := decodeMap(t, body)["object_id"].(string)
	url := "/api/v1/objects/" + oid + "/metadata"

	const n = 24
	revs := make(chan int64, n)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			resp, patchBody := httpJSON(t, env.ts, "PATCH", url, map[string]any{
				strconv.Itoa(i): map[string]any{"value": i},
			})
			if resp.StatusCode != 200 {
				t.Errorf("patch %d status=%d body=%s", i, resp.StatusCode, patchBody)
				return
			}
			rev, _ := decodeMap(t, patchBody)["metadata_revision"].(json.Number).Int64()
			revs <- rev
		}(i)
	}
	wg.Wait()
	close(revs)

	seenRevs := map[int64]bool{}
	for r := range revs {
		seenRevs[r] = true
	}
	for r := int64(2); r <= 25; r++ {
		if !seenRevs[r] {
			t.Fatalf("missing revision %d", r)
		}
	}

	_, finalBody := httpJSON(t, env.ts, "GET", url, nil)
	final := decodeMap(t, finalBody)
	if final["metadata_revision"].(json.Number).String() != "25" {
		t.Fatalf("final rev=%v", final["metadata_revision"])
	}
	custom := final["custom_metadata"].(map[string]any)
	if len(custom) != n {
		t.Fatalf("custom len=%d, want %d", len(custom), n)
	}
	workers.mu.Lock()
	putCount := len(workers.puts)
	workers.mu.Unlock()
	if putCount != 2 {
		t.Fatalf("puts=%d, want 2", putCount)
	}
}

func TestInvalidPatchIs400AndTransactionDoesNotChange(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte{}, nil)
	obj := decodeMap(t, body)
	url := "/api/v1/objects/" + obj["object_id"].(string) + "/metadata"

	invalids := []string{
		"[]", "null", "false", "5", `"text"`, "{broken", "",
		`{"a":NaN}`, `{"a":Infinity}`, `{"a":1e999}`,
		`{"x":"` + strings.Repeat("x", 65536) + `"}`,
		`{"x":` + strings.Repeat("[", 1100) + "0" + strings.Repeat("]", 1100) + "}",
	}
	for i, raw := range invalids {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			resp, errBody := httpJSON(t, env.ts, "PATCH", url, raw, map[string]string{"Content-Type": "application/json"})
			assertErrorEnvelope(t, resp, errBody, 400, "invalid_request")
			_, gotBody := httpJSON(t, env.ts, "GET", url, nil)
			if !reflect.DeepEqual(decodeMap(t, gotBody), obj) {
				t.Fatalf("metadata modified after invalid patch")
			}
		})
	}
}

func TestPatchRequiresJSONAndPublicIDErrorsAreConsistent(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	for _, tc := range []struct {
		id     string
		status int
		code   string
	}{
		{"not-a-uuid", 400, "invalid_request"},
		{uuid.NewString(), 404, "object_not_found"},
	} {
		base := "/api/v1/objects/" + tc.id
		for _, call := range []struct {
			method, path string
			body         any
		}{
			{"GET", base, nil},
			{"GET", base + "/metadata", nil},
			{"PATCH", base + "/metadata", map[string]any{}},
			{"DELETE", base, nil},
		} {
			resp, body := httpJSON(t, env.ts, call.method, call.path, call.body)
			assertErrorEnvelope(t, resp, body, tc.status, tc.code)
		}
	}

	_, body := putObject(t, env.ts, []byte{}, nil)
	oid := decodeMap(t, body)["object_id"].(string)
	resp, errBody := httpJSON(t, env.ts, "PATCH", "/api/v1/objects/"+oid+"/metadata", "{}")
	assertErrorEnvelope(t, resp, errBody, 400, "invalid_request")

	// Malformed multipart variants
	badUploads := []struct {
		ct   string
		body string
	}{
		{"text/plain", "not multipart"},
		{"multipart/form-data", "broken"},
		{"multipart/form-data; boundary=BOUND", "bad"},
		{"multipart/form-data; boundary=B", "--B\r\nContent-Disposition: form-data; name=\"other\"; filename=\"x\"\r\n\r\nx\r\n--B--\r\n"},
		{"multipart/form-data; boundary=B", "--B\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x\"\r\n\r\nx\r\n--B\r\nContent-Disposition: form-data; name=\"file\"; filename=\"y\"\r\n\r\ny\r\n--B--\r\n"},
	}
	for _, u := range badUploads {
		r, b := httpJSON(t, env.ts, "POST", "/api/v1/objects", u.body, map[string]string{"Content-Type": u.ct})
		assertErrorEnvelope(t, r, b, 400, "invalid_request")
	}

	listResp, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects", nil)
	if listResp.StatusCode != 200 {
		t.Fatalf("list status=%d, want 200", listResp.StatusCode)
	}
}

func TestListAndAllRoutesHideIncompleteDeletingDeleted(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, activeBody := putObject(t, env.ts, []byte{}, nil)
	active := decodeMap(t, activeBody)

	hidden := makeManifest([]byte("abcdef"), 4)
	_ = env.app.Store().CreateUpload(hidden)

	workers.mu.Lock()
	workers.offline["worker4"] = true
	workers.mu.Unlock()

	_, delBody := putObject(t, env.ts, []byte("hello"), nil)
	deletingID := decodeMap(t, delBody)["object_id"].(string)

	delResp, delErr := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+deletingID, nil)
	assertErrorEnvelope(t, delResp, delErr, 503, "deletion_pending")

	for _, oid := range []string{hidden.ObjectID.String(), deletingID} {
		base := "/api/v1/objects/" + oid
		for _, call := range []struct {
			method, path string
			body         any
		}{
			{"GET", base, nil},
			{"GET", base + "/metadata", nil},
			{"PATCH", base + "/metadata", map[string]any{"x": 1}},
		} {
			r, b := httpJSON(t, env.ts, call.method, call.path, call.body)
			assertErrorEnvelope(t, r, b, 404, "object_not_found")
		}
	}
	r, b := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+hidden.ObjectID.String(), nil)
	assertErrorEnvelope(t, r, b, 404, "object_not_found")

	_, listBody := httpJSON(t, env.ts, "GET", "/api/v1/objects", nil)
	summary := map[string]any{
		"object_id":    active["object_id"],
		"name":         active["name"],
		"size_bytes":   active["size_bytes"],
		"content_type": active["content_type"],
	}
	if !reflect.DeepEqual(decodeMap(t, listBody), map[string]any{"objects": []any{summary}}) {
		t.Fatalf("list=%s", listBody)
	}

	workers.mu.Lock()
	workers.offline = map[string]bool{}
	workers.mu.Unlock()
	finishDeletion(t, env, deletingID)

	r, b = httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+deletingID, nil)
	assertErrorEnvelope(t, r, b, 404, "object_not_found")
	_, listBody2 := httpJSON(t, env.ts, "GET", "/api/v1/objects", nil)
	if !reflect.DeepEqual(decodeMap(t, listBody2), map[string]any{"objects": []any{summary}}) {
		t.Fatalf("list2=%s", listBody2)
	}
}

func TestDeleteRecordsDurableIntentBeforeAllFourWorkerEffects(t *testing.T) {
	for _, data := range [][]byte{{}, []byte("abcdefgh")} {
		t.Run(strconv.Itoa(len(data)), func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, func(c *common.ControllerConfig) { c.ChunkSizeBytes = 4 })
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, data, nil)
			oid := uuid.MustParse(decodeMap(t, body)["object_id"].(string))

			var obsMu sync.Mutex
			observed := map[string]bool{}
			workers.mu.Lock()
			workers.observeCleanup = func(req *http.Request, _ []byte) {
				if st, _ := env.app.Store().ObjectState(oid); st != "DELETING" {
					t.Errorf("state=%q, want DELETING", st)
				}
				if pc, _ := env.app.Store().PendingCleanup(); len(pc) == 0 {
					t.Errorf("expected pending cleanup")
				}
				if objs, _ := env.app.Store().ListObjects(); len(objs) != 0 {
					t.Errorf("expected empty list_objects")
				}
				obsMu.Lock()
				observed[req.URL.Hostname()] = true
				obsMu.Unlock()
			}
			workers.mu.Unlock()

			resp, delBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid.String(), nil)
			if resp.StatusCode != 204 || len(delBody) != 0 {
				t.Fatalf("delete status=%d body=%q", resp.StatusCode, delBody)
			}
			obsMu.Lock()
			if len(observed) != 4 {
				obsMu.Unlock()
				t.Fatalf("observed=%v, want all 4 workers", observed)
			}
			obsMu.Unlock()

			workers.mu.Lock()
			for _, w := range common.WorkerIDs {
				if workers.tombstones[w][oid.String()] == nil || len(workers.chunks[w]) != 0 {
					workers.mu.Unlock()
					t.Fatalf("worker %s cleanup incomplete", w)
				}
			}
			workers.mu.Unlock()
			if ops, _ := env.app.Store().PendingOperations(); len(ops) != 0 {
				t.Fatalf("pending ops=%v", ops)
			}
			if pc, _ := env.app.Store().PendingCleanup(); len(pc) != 0 {
				t.Fatalf("pending cleanup=%v", pc)
			}
		})
	}
}

func TestInvalidCleanupReceiptsCannotCompletePublicDelete(t *testing.T) {
	bads := []map[string]any{
		{"cleanup_complete": false},
		{"cleanup_complete": 1},
		{"boot_id": uuid.NewString()},
		{"storage_id": uuid.NewString()},
		{"worker_id": "worker4"},
		{"generation": uuid.NewString()},
		{"object_id": uuid.NewString()},
		{"operation_id": uuid.NewString()},
		{"operation_sequence": 987654},
		{"controller_epoch": 999},
	}
	for i, bad := range bads {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, []byte("hello"), nil)
			oid := decodeMap(t, body)["object_id"].(string)

			workers.mu.Lock()
			workers.cleanupReply = func(req *http.Request, _ []byte, orig *http.Response) (*http.Response, error) {
				if req.URL.Hostname() == "worker1" {
					raw, _ := io.ReadAll(orig.Body)
					_ = orig.Body.Close()
					m := decodeMap(t, raw)
					for k, v := range bad {
						m[k] = v
					}
					return jsonResponse(200, m), nil
				}
				return orig, nil
			}
			workers.mu.Unlock()

			resp, errBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
			assertErrorEnvelope(t, resp, errBody, 503, "deletion_pending")
			pc, _ := env.app.Store().PendingCleanup()
			foundW1 := false
			for _, n := range pc {
				if n["worker_id"] == "worker1" {
					foundW1 = true
				}
			}
			if !foundW1 {
				t.Fatalf("worker1 missing from pending cleanup")
			}
			if st, _ := env.app.Store().ObjectState(uuid.MustParse(oid)); st != "DELETING" {
				t.Fatalf("state=%q", st)
			}

			workers.mu.Lock()
			workers.cleanupReply = nil
			workers.mu.Unlock()
			finishDeletion(t, env, oid)
		})
	}
}

func TestLostCleanupAcknowledgementsRetrySameIntent(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	oid := decodeMap(t, body)["object_id"].(string)

	var seenMu sync.Mutex
	var seen []map[string]any
	workers.mu.Lock()
	workers.cleanupReply = func(req *http.Request, reqBody []byte, orig *http.Response) (*http.Response, error) {
		if req.URL.Hostname() == "worker1" {
			_ = orig.Body.Close()
			seenMu.Lock()
			seen = append(seen, decodeMap(t, reqBody))
			seenMu.Unlock()
			return nil, context.DeadlineExceeded
		}
		return orig, nil
	}
	workers.mu.Unlock()

	resp, errBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
	assertErrorEnvelope(t, resp, errBody, 503, "deletion_pending")

	seenMu.Lock()
	if len(seen) < 2 {
		seenMu.Unlock()
		t.Fatalf("seen=%d, want >=2", len(seen))
	}
	for _, s := range seen {
		if !reflect.DeepEqual(s, seen[0]) {
			seenMu.Unlock()
			t.Fatalf("intent changed on retry")
		}
	}
	firstSeen := seen[0]
	seenMu.Unlock()

	workers.mu.Lock()
	if len(workers.chunks["worker1"]) != 0 {
		workers.mu.Unlock()
		t.Fatalf("worker1 still has chunks")
	}
	workers.cleanupReply = nil
	workers.mu.Unlock()

	finishDeletion(t, env, oid)
	workers.mu.Lock()
	if !reflect.DeepEqual(workers.tombstones["worker1"][oid], firstSeen) {
		workers.mu.Unlock()
		t.Fatalf("tombstone body mismatch")
	}
	workers.mu.Unlock()
}

func TestRestartDuringCleanupReissuesPendingIntentAndPreservesOtherObjects(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env1 := startTestEnv(t, workers, nil)
	dbPath := env1.app.Config().DatabasePath
	registerAll(t, env1, false, 100_000_000)

	_, retBody := putObject(t, env1.ts, []byte("hello"), map[string]any{"keep": true})
	retained := decodeMap(t, retBody)
	_, objBody := putObject(t, env1.ts, []byte("hello"), nil)
	oid := uuid.MustParse(decodeMap(t, objBody)["object_id"].(string))

	ctx, cancel := context.WithCancel(context.Background())
	workers.mu.Lock()
	workers.cleanupReply = func(req *http.Request, _ []byte, orig *http.Response) (*http.Response, error) {
		if req.URL.Hostname() == "worker2" {
			_ = orig.Body.Close()
			cancel()
			return nil, context.Canceled
		}
		return orig, nil
	}
	workers.mu.Unlock()

	if err := env1.app.Transfers().Delete(ctx, oid); !errors.Is(err, context.Canceled) {
		t.Fatalf("Delete err=%v, want context.Canceled", err)
	}
	old, _ := env1.app.Store().CleanupIntent(oid)
	if st, _ := env1.app.Store().ObjectState(oid); st != "DELETING" {
		t.Fatalf("state=%q", st)
	}
	env1.ts.Close()
	_ = env1.app.Close()

	workers.mu.Lock()
	workers.cleanupReply = nil
	workers.mu.Unlock()

	env2 := startTestEnvAt(t, dbPath, workers, nil)
	registerAll(t, env2, false, 100_000_000)
	if st, _ := env2.app.Store().ObjectState(oid); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}

	workers.mu.Lock()
	replay := workers.tombstones["worker2"][oid.String()]
	workers.mu.Unlock()
	repEpoch, _ := replay["controller_epoch"].(json.Number).Int64()
	repSeq, _ := replay["operation_sequence"].(json.Number).Int64()
	if repEpoch <= old["controller_epoch"].(int64) ||
		repSeq <= old["operation_sequence"].(int64) ||
		replay["operation_id"] == old["operation_id"] {
		t.Fatalf("replay=%v old=%v", replay, old)
	}

	_, gotRetMeta := httpJSON(t, env2.ts, "GET", fmt.Sprintf("/api/v1/objects/%s/metadata", retained["object_id"]), nil)
	if !reflect.DeepEqual(decodeMap(t, gotRetMeta), retained) {
		t.Fatalf("retained metadata altered")
	}
	_, gotRetData := httpJSON(t, env2.ts, "GET", fmt.Sprintf("/api/v1/objects/%s", retained["object_id"]), nil)
	if string(gotRetData) != "hello" {
		t.Fatalf("retained data=%q", gotRetData)
	}
	delResp, delErr := httpJSON(t, env2.ts, "DELETE", "/api/v1/objects/"+oid.String(), nil)
	assertErrorEnvelope(t, delResp, delErr, 404, "object_not_found")
}

func TestPatchDeleteRacesNeverUpdateAHiddenObject(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	workers.mu.Lock()
	workers.offline["worker4"] = true
	workers.mu.Unlock()

	for i := 0; i < 8; i++ {
		_, body := putObject(t, env.ts, []byte{}, nil)
		oid := decodeMap(t, body)["object_id"].(string)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var patchStatus int
		var delResp *http.Response
		var delBody []byte

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			r, _ := httpJSON(t, env.ts, "PATCH", "/api/v1/objects/"+oid+"/metadata", map[string]any{"raced": true})
			patchStatus = r.StatusCode
		}()
		go func() {
			defer wg.Done()
			<-start
			delResp, delBody = httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
		}()
		close(start)
		wg.Wait()

		if patchStatus != 200 && patchStatus != 404 {
			t.Fatalf("patchStatus=%d", patchStatus)
		}
		assertErrorEnvelope(t, delResp, delBody, 503, "deletion_pending")
		hidden, _ := env.app.Store().GetManifest(uuid.MustParse(oid), true)
		wantRev := int64(1)
		if patchStatus == 200 {
			wantRev = 2
		}
		if hidden.MetadataRevision != wantRev {
			t.Fatalf("rev=%d, want %d", hidden.MetadataRevision, wantRev)
		}
		laterResp, laterBody := httpJSON(t, env.ts, "PATCH", "/api/v1/objects/"+oid+"/metadata", map[string]any{"later": 1})
		assertErrorEnvelope(t, laterResp, laterBody, 404, "object_not_found")
	}

	_, listBody := httpJSON(t, env.ts, "GET", "/api/v1/objects", nil)
	if !reflect.DeepEqual(decodeMap(t, listBody), map[string]any{"objects": []any{}}) {
		t.Fatalf("list=%s", listBody)
	}
}

func TestDelayedPutReceiptAndWriteCannotRevivePubliclyDeletedObject(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var obj common.ObjectMetadata
	_ = json.Unmarshal(body, &obj)
	chunk := obj.Chunks[0]

	op, err := env.app.Store().CreatePutIntent(obj.ObjectID, chunk.ChunkID, "worker3", false, false)
	if err != nil {
		t.Fatalf("CreatePutIntent: %v", err)
	}
	hdrs := common.ChunkPutHeaders{
		MutationHeaders: common.MutationHeaders{
			ObjectID:        obj.ObjectID,
			Generation:      obj.Generation,
			OperationID:     uuid.MustParse(op["operation_id"].(string)),
			ControllerEpoch: op["controller_epoch"].(int64),
			OperationSeq:    op["operation_sequence"].(int64),
		},
		SHA256:      chunk.SHA256,
		LengthBytes: chunk.SizeBytes,
	}.ToHeaders()

	req, _ := http.NewRequest("PUT", "http://worker3:8000/internal/chunks/"+chunk.ChunkID.String(), bytes.NewReader([]byte("hello")))
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	putResp, err := workers.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip PUT: %v", err)
	}
	putBytes, _ := io.ReadAll(putResp.Body)
	_ = putResp.Body.Close()

	var delayedReceipt common.ChunkReceipt
	if err := common.DecodeModel(putBytes, &delayedReceipt); err != nil {
		t.Fatalf("DecodeModel receipt: %v", err)
	}

	delResp, _ := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+obj.ObjectID.String(), nil)
	if delResp.StatusCode != 204 {
		t.Fatalf("delete status=%d, want 204", delResp.StatusCode)
	}

	assertAPIError(t, env.app.Store().RecordReceipt(delayedReceipt), 409, "stale_operation")

	req2, _ := http.NewRequest("PUT", "http://worker3:8000/internal/chunks/"+chunk.ChunkID.String(), bytes.NewReader([]byte("hello")))
	for k, v := range hdrs {
		req2.Header.Set(k, v)
	}
	putResp2, _ := workers.RoundTrip(req2)
	_ = putResp2.Body.Close()
	if putResp2.StatusCode != 409 {
		t.Fatalf("delayed write status=%d, want 409", putResp2.StatusCode)
	}
	_, err = env.app.Store().CreatePutIntent(obj.ObjectID, chunk.ChunkID, "worker1", false, false)
	assertAPIError(t, err, 409, "")
	assertAPIError(t, env.app.Store().PublishUpload(obj.ObjectID), 409, "")

	if objs, _ := env.app.Store().ListObjects(); len(objs) != 0 {
		t.Fatalf("list=%v", objs)
	}
	workers.mu.Lock()
	for _, w := range common.WorkerIDs {
		if len(workers.chunks[w]) != 0 {
			workers.mu.Unlock()
			t.Fatalf("worker %s still has chunks", w)
		}
	}
	workers.mu.Unlock()
}

func TestOfflineWorkerDoesNotPreventOtherCleanupAndRetry(t *testing.T) {
	for _, offline := range []string{"worker1", "worker4"} {
		t.Run(offline, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, []byte("hello"), nil)
			oid := decodeMap(t, body)["object_id"].(string)

			workers.mu.Lock()
			workers.offline[offline] = true
			workers.mu.Unlock()

			resp, errBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
			assertErrorEnvelope(t, resp, errBody, 503, "deletion_pending")
			pc, _ := env.app.Store().PendingCleanup()
			if len(pc) != 1 || pc[0]["object_id"] != oid || pc[0]["worker_id"] != offline || pc[0]["acknowledged"] != int64(0) {
				t.Fatalf("pending cleanup=%v", pc)
			}

			op, _ := env.app.Store().CleanupIntent(uuid.MustParse(oid))
			resp2, errBody2 := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
			assertErrorEnvelope(t, resp2, errBody2, 503, "deletion_pending")
			op2, _ := env.app.Store().CleanupIntent(uuid.MustParse(oid))
			if !reflect.DeepEqual(op, op2) {
				t.Fatalf("cleanup intent changed")
			}

			workers.mu.Lock()
			workers.offline = map[string]bool{}
			workers.mu.Unlock()
			finishDeletion(t, env, oid)
		})
	}
}

func TestDeletionHidesBeforeWaitingForTransferLock(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	oid := uuid.MustParse(decodeMap(t, body)["object_id"].(string))

	transfers := env.app.Transfers()
	if err := transfers.AcquireLock(context.Background()); err != nil {
		t.Fatalf("AcquireLock: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- transfers.Delete(context.Background(), oid)
	}()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if st, _ := env.app.Store().ObjectState(oid); st == "DELETING" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case err := <-done:
		t.Fatalf("Delete finished early while lock held: %v", err)
	default:
	}

	if st, _ := env.app.Store().ObjectState(oid); st != "DELETING" {
		t.Fatalf("state=%q, want DELETING", st)
	}
	if pc, _ := env.app.Store().PendingCleanup(); len(pc) == 0 {
		t.Fatalf("expected pending cleanup")
	}
	_, patchErr := env.app.Store().PatchMetadata(oid, map[string]any{"too_late": true})
	assertAPIError(t, patchErr, 404, "")
	if objs, _ := env.app.Store().ListObjects(); len(objs) != 0 {
		t.Fatalf("list=%v", objs)
	}

	transfers.ReleaseLock()
	if err := <-done; err != nil {
		t.Fatalf("Delete: %v", err)
	}

	metaResp, metaBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String()+"/metadata", nil)
	assertErrorEnvelope(t, metaResp, metaBody, 404, "object_not_found")
}

func TestWorkerErrorsArePendingDeletionNotPublicConflicts(t *testing.T) {
	responses := []func() *http.Response{
		func() *http.Response {
			return &http.Response{StatusCode: 409, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}
		},
		func() *http.Response {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}
		},
		func() *http.Response {
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("not JSON"))}
		},
	}

	for i, mkResp := range responses {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, []byte("hello"), nil)
			oid := decodeMap(t, body)["object_id"].(string)

			workers.mu.Lock()
			workers.cleanupReply = func(req *http.Request, _ []byte, orig *http.Response) (*http.Response, error) {
				if req.URL.Hostname() == "worker1" {
					_ = orig.Body.Close()
					return mkResp(), nil
				}
				return orig, nil
			}
			workers.mu.Unlock()

			resp, errBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
			assertErrorEnvelope(t, resp, errBody, 503, "deletion_pending")
			if st, _ := env.app.Store().ObjectState(uuid.MustParse(oid)); st != "DELETING" {
				t.Fatalf("state=%q, want DELETING", st)
			}
		})
	}
}

func TestNewWorkerBootDuringCleanupRejectsOldReceipt(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	oid := decodeMap(t, body)["object_id"].(string)

	workers.mu.Lock()
	workers.cleanupReply = func(req *http.Request, _ []byte, orig *http.Response) (*http.Response, error) {
		if req.URL.Hostname() == "worker1" {
			workers.mu.Lock()
			id := workers.identities["worker1"]
			id.BootID = uuid.New()
			workers.identities["worker1"] = id
			workers.mu.Unlock()
			_, _ = env.app.Registry().Register(id)
		}
		return orig, nil
	}
	workers.mu.Unlock()

	resp, errBody := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid, nil)
	assertErrorEnvelope(t, resp, errBody, 503, "deletion_pending")
	pc, _ := env.app.Store().PendingCleanup()
	found := false
	for _, n := range pc {
		if n["worker_id"] == "worker1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected worker1 in pending cleanup")
	}

	workers.mu.Lock()
	workers.cleanupReply = nil
	workers.mu.Unlock()
	finishDeletion(t, env, oid)
}

func TestRevisionConflictIs409WithoutPartialUpdate(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte{}, nil)
	oid := decodeMap(t, body)["object_id"].(string)

	if err := env.app.Store().WithTx(func(conn *sql.Conn) error {
		_, err := conn.ExecContext(context.Background(), "UPDATE objects SET metadata_revision=? WHERE object_id=?", int64(1<<63-1), oid)
		return err
	}); err != nil {
		t.Fatalf("update rev: %v", err)
	}

	_, beforeBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid+"/metadata", nil)
	resp, errBody := httpJSON(t, env.ts, "PATCH", "/api/v1/objects/"+oid+"/metadata", map[string]any{"x": true})
	assertErrorEnvelope(t, resp, errBody, 409, "metadata_revision_exhausted")

	_, afterBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid+"/metadata", nil)
	if !reflect.DeepEqual(decodeMap(t, afterBody), decodeMap(t, beforeBody)) {
		t.Fatalf("metadata changed after 409")
	}
}

func TestUnexpectedPublicFailuresHaveSanitizedEnvelope(t *testing.T) {
	cases := []struct {
		name   string
		method string
		path   func(oid string) string
		setup  func(t *testing.T, env *testEnv)
	}{
		{
			name:   "list_objects",
			method: "GET",
			path:   func(string) string { return "/api/v1/objects" },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), "ALTER TABLE objects RENAME TO objects_hidden")
					return err
				})
			},
		},
		{
			name:   "get_manifest",
			method: "GET",
			path:   func(oid string) string { return "/api/v1/objects/" + oid + "/metadata" },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), "ALTER TABLE objects RENAME TO objects_hidden")
					return err
				})
			},
		},
		{
			name:   "patch_metadata",
			method: "PATCH",
			path:   func(oid string) string { return "/api/v1/objects/" + oid + "/metadata" },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), `CREATE TRIGGER fail_patch BEFORE UPDATE ON objects
						BEGIN SELECT RAISE(ABORT, 'private storage path /do/not/expose'); END`)
					return err
				})
			},
		},
		{
			name:   "upload",
			method: "POST",
			path:   func(string) string { return "/api/v1/objects" },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), `CREATE TRIGGER fail_upload BEFORE INSERT ON objects
						BEGIN SELECT RAISE(ABORT, 'private storage path /do/not/expose'); END`)
					return err
				})
			},
		},
		{
			name:   "download",
			method: "GET",
			path:   func(oid string) string { return "/api/v1/objects/" + oid },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), "ALTER TABLE objects RENAME TO objects_hidden")
					return err
				})
			},
		},
		{
			name:   "delete",
			method: "DELETE",
			path:   func(oid string) string { return "/api/v1/objects/" + oid },
			setup: func(t *testing.T, env *testEnv) {
				_ = env.app.Store().WithTx(func(conn *sql.Conn) error {
					_, err := conn.ExecContext(context.Background(), `CREATE TRIGGER fail_delete BEFORE INSERT ON tombstones
						BEGIN SELECT RAISE(ABORT, 'private storage path /do/not/expose'); END`)
					return err
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workers := newWorkerDouble(makeIdentities())
			env := startTestEnv(t, workers, nil)
			registerAll(t, env, false, 100_000_000)

			_, body := putObject(t, env.ts, []byte{}, nil)
			oid := decodeMap(t, body)["object_id"].(string)

			tc.setup(t, env)

			var resp *http.Response
			var errBody []byte
			if tc.method == "POST" {
				resp, errBody = uploadMultipart(t, env.ts, "x", "", []byte{}, nil)
			} else if tc.method == "PATCH" {
				resp, errBody = httpJSON(t, env.ts, tc.method, tc.path(oid), map[string]any{})
			} else {
				resp, errBody = httpJSON(t, env.ts, tc.method, tc.path(oid), nil)
			}
			assertErrorEnvelope(t, resp, errBody, 500, "internal_error")
			if strings.Contains(string(errBody), "private") || strings.Contains(string(errBody), "/do/not/expose") {
				t.Fatalf("leaked internal detail: %s", errBody)
			}
		})
	}
}
