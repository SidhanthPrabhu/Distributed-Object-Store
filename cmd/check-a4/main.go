// Manual real-service A4 acceptance probe. Run from the repository root.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

var (
	baseURL = func() string {
		if v := os.Getenv("OBJECT_STORE_A4_TEST_URL"); v != "" {
			return strings.TrimRight(v, "/")
		}
		return "http://127.0.0.1:8000"
	}()
	workers    = common.WorkerIDs[:]
	httpClient = &http.Client{
		Timeout:       40 * time.Second,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: common.NoRedirect,
	}
)

type transportErr struct{ msg string }

func (e transportErr) Error() string { return e.msg }

func compose(stdinData []byte, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	if stdinData != nil {
		cmd.Stdin = bytes.NewReader(stdinData)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker compose %v failed: %w: %s", args, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func mustCompose(stdinData []byte, args ...string) string {
	out, err := compose(stdinData, args...)
	if err != nil {
		panic(err)
	}
	return out
}

func inside(service, subcmd string, payload any, extraArgs ...string) map[string]any {
	var stdinBytes []byte
	if payload != nil {
		var err error
		stdinBytes, err = json.Marshal(payload)
		if err != nil {
			panic(err)
		}
	}
	args := append([]string{"exec", "-T", service, "/usr/local/bin/inspect-db", subcmd}, extraArgs...)
	out := mustCompose(stdinBytes, args...)
	dec := json.NewDecoder(strings.NewReader(out))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		panic(fmt.Errorf("decode inspect-db %s %s output %q: %w", service, subcmd, out, err))
	}
	return m
}

func decodeJSONValue(raw []byte) any {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		panic(fmt.Errorf("decode JSON %q: %w", string(raw), err))
	}
	return v
}

func call(method, path string, body any, contentType string) (int, any, error) {
	var bodyReader io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		bodyReader = bytes.NewReader(b)
	case string:
		bodyReader = strings.NewReader(b)
	case map[string]any:
		raw, err := json.Marshal(b)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(raw)
		contentType = "application/json"
	default:
		return 0, nil, fmt.Errorf("unsupported body type %T", body)
	}

	req, err := http.NewRequest(method, baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, transportErr{err.Error()}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, transportErr{err.Error()}
	}

	var parsed any = raw
	ct, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if ct == "application/json" {
		parsed = decodeJSONValue(raw)
	}
	if resp.StatusCode >= 400 {
		m := parsed.(map[string]any)
		errObj := m["error"].(map[string]any)
		if errObj["request_id"] != resp.Header.Get("X-Request-ID") {
			panic(fmt.Errorf("request_id mismatch: body=%v header=%q",
				errObj["request_id"], resp.Header.Get("X-Request-ID")))
		}
	}
	return resp.StatusCode, parsed, nil
}

func mustCall(method, path string, body any, contentType string) (int, any) {
	status, data, err := call(method, path, body, contentType)
	if err != nil {
		panic(err)
	}
	return status, data
}

func waitFor(label string, check func() (bool, error)) {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		ok, err := check()
		if err == nil && ok {
			return
		}
		if err != nil {
			var te transportErr
			if !errors.As(err, &te) {
				panic(err)
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	panic("Timed out: " + label)
}

func workerHTTP(worker, path, method string, headers map[string]string, bodyB64 *string) (map[string]any, error) {
	payload := map[string]any{
		"worker": worker,
		"path":   path,
	}
	if method != "" {
		payload["method"] = method
	}
	if headers != nil {
		payload["headers"] = headers
	}
	if bodyB64 != nil {
		payload["body"] = *bodyB64
	}
	res := inside("controller", "worker-http", payload)
	if te, ok := res["transport_error"].(string); ok {
		return nil, transportErr{te}
	}
	return res, nil
}

func ready() (bool, error) {
	status, _, err := call(http.MethodGet, "/health/ready", nil, "")
	if err != nil || status != http.StatusOK {
		return false, err
	}
	for _, w := range workers {
		res, err := workerHTTP(w, "/health/ready", "", nil, nil)
		if err != nil {
			return false, err
		}
		st, _ := res["status"].(json.Number).Int64()
		if st != 200 {
			return false, nil
		}
	}
	return true, nil
}

func snapshot(obj map[string]any) map[string]map[string]any {
	chunks := obj["chunks"].([]any)
	cids := make([]string, len(chunks))
	for i, c := range chunks {
		cids[i] = c.(map[string]any)["chunk_id"].(string)
	}
	payload := map[string]any{
		"object_id": obj["object_id"],
		"chunks":    cids,
	}
	out := make(map[string]map[string]any, len(workers))
	for _, w := range workers {
		out[w] = inside(w, "a4-snapshot", payload)
	}
	return out
}

func upload(data []byte) map[string]any {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.SetBoundary("a4" + strings.ReplaceAll(uuid.NewString(), "-", ""))
	_ = mw.WriteField("metadata", `{"keep":{"values":[true,null,1]},"version":0}`)

	hdr := make(textproto.MIMEHeader)
	hdr.Set("Content-Disposition", `form-data; name="file"; filename="a4-disposable.bin"`)
	hdr.Set("Content-Type", "application/octet-stream")
	part, err := mw.CreatePart(hdr)
	if err != nil {
		panic(err)
	}
	if _, err := part.Write(data); err != nil {
		panic(err)
	}
	if err := mw.Close(); err != nil {
		panic(err)
	}

	status, obj := mustCall(http.MethodPost, "/api/v1/objects", buf.Bytes(), "multipart/form-data; boundary="+mw.Boundary())
	if status != http.StatusCreated {
		panic(fmt.Errorf("upload failed status=%d obj=%v", status, obj))
	}
	return obj.(map[string]any)
}

func assertHidden(oid string) {
	checks := []struct {
		method string
		suffix string
		body   any
	}{
		{http.MethodGet, "", nil},
		{http.MethodGet, "/metadata", nil},
		{http.MethodPatch, "/metadata", map[string]any{"later": true}},
	}
	for _, c := range checks {
		status, res := mustCall(c.method, "/api/v1/objects/"+oid+c.suffix, c.body, "")
		if status != 404 {
			panic(fmt.Errorf("expected 404 for %s %s, got %d", c.method, c.suffix, status))
		}
		code := res.(map[string]any)["error"].(map[string]any)["code"]
		if code != "object_not_found" {
			panic(fmt.Errorf("expected object_not_found, got %v", code))
		}
	}
	_, listData := mustCall(http.MethodGet, "/api/v1/objects", nil, "")
	for _, item := range listData.(map[string]any)["objects"].([]any) {
		if item.(map[string]any)["object_id"] == oid {
			panic(fmt.Errorf("hidden object %s still present in list", oid))
		}
	}
}

func jsonEqual(a, b any) bool {
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ab, bb)
}

func durableMetadata(obj map[string]any) map[string]any {
	cp := make(map[string]any, len(obj))
	for k, v := range obj {
		cp[k] = v
	}
	rawChunks := obj["chunks"].([]any)
	stripped := make([]any, len(rawChunks))
	for i, c := range rawChunks {
		cm := c.(map[string]any)
		nc := make(map[string]any, len(cm))
		for k, v := range cm {
			if k != "locations" {
				nc[k] = v
			}
		}
		stripped[i] = nc
	}
	cp["chunks"] = stripped
	return cp
}

func assertSurvivorRecovered(before map[string]any, urlPath string, payload []byte) {
	chunkIDs := map[string]bool{}
	for _, c := range before["chunks"].([]any) {
		chunkIDs[c.(map[string]any)["chunk_id"].(string)] = true
	}

	waitFor("all four workers healthy and survivor repairs finished", func() (bool, error) {
		status, rawReport, err := call(http.MethodGet, "/api/v1/admin/status", nil, "")
		if err != nil {
			return false, err
		}
		if status != 200 {
			panic(fmt.Errorf("status check returned %d: %v", status, rawReport))
		}
		report := rawReport.(map[string]any)
		healthy := map[string]bool{}
		for _, item := range report["workers"].([]any) {
			w := item.(map[string]any)
			if w["state"] == "HEALTHY" {
				healthy[w["worker_id"].(string)] = true
			}
		}
		if len(healthy) != len(workers) {
			return false, nil
		}
		for _, key := range []string{"replication_deficits", "repairs"} {
			for _, item := range report[key].([]any) {
				cid, _ := item.(map[string]any)["chunk_id"].(string)
				if chunkIDs[cid] {
					return false, nil
				}
			}
		}
		return true, nil
	})

	status, rawAfter := mustCall(http.MethodGet, urlPath+"/metadata", nil, "")
	if status != 200 {
		panic(fmt.Errorf("GET survivor metadata failed: %d %v", status, rawAfter))
	}
	after := rawAfter.(map[string]any)

	expected := durableMetadata(before)
	actual := durableMetadata(after)
	if len(expected) != len(actual) {
		panic(fmt.Errorf("metadata keys mismatch"))
	}
	for field, ev := range expected {
		if !jsonEqual(actual[field], ev) {
			panic(fmt.Errorf("field %s mismatch: expected=%v actual=%v", field, ev, actual[field]))
		}
	}

	expectedFiles := map[string]map[string]any{}
	for _, w := range workers {
		expectedFiles[w] = map[string]any{}
	}
	for _, c := range after["chunks"].([]any) {
		cm := c.(map[string]any)
		holders := cm["locations"].([]any)
		distinct := map[string]bool{}
		for _, h := range holders {
			distinct[h.(string)] = true
		}
		if len(holders) != 2 || len(distinct) != 2 {
			panic(fmt.Errorf("unexpected holders for %v: %v", cm["chunk_id"], holders))
		}
		for _, h := range holders {
			w := h.(string)
			expectedFiles[w]["chunks/"+cm["chunk_id"].(string)+".bin"] = map[string]any{
				"size_bytes": cm["size_bytes"],
				"sha256":     cm["sha256"],
			}
		}
	}

	for w, records := range snapshot(after) {
		if !jsonEqual(records["files"], expectedFiles[w]) {
			panic(fmt.Errorf("files mismatch on %s: expected=%v actual=%v", w, expectedFiles[w], records["files"]))
		}
		validFiles := map[string]bool{}
		for _, p := range records["placements"].([]any) {
			pm := p.(map[string]any)
			if pm["state"] == "valid" {
				validFiles["chunks/"+pm["chunk_id"].(string)+".bin"] = true
			}
		}
		expectedKeys := map[string]bool{}
		for k := range expectedFiles[w] {
			expectedKeys[k] = true
		}
		if !reflect.DeepEqual(validFiles, expectedKeys) {
			panic(fmt.Errorf("valid placements mismatch on %s: valid=%v expected=%v", w, validFiles, expectedKeys))
		}
	}

	dlStatus, downloaded := mustCall(http.MethodGet, urlPath, nil, "")
	if dlStatus != 200 || !bytes.Equal(downloaded.([]byte), payload) {
		panic(fmt.Errorf("survivor download mismatch: status=%d", dlStatus))
	}
}

func run() error {
	var created []string
	result := map[string]any{}

	cleanup := func() {
		_, _ = compose(nil, "start", "controller", "worker4")
		waitFor("cleanup availability", func() (bool, error) {
			status, _, err := call(http.MethodGet, "/health/ready", nil, "")
			return status == 200, err
		})
		for _, oid := range created {
			status, _, err := call(http.MethodDelete, "/api/v1/objects/"+oid, nil, "")
			if err != nil {
				continue
			}
			if status != 204 && status != 404 && status != 503 {
				panic(fmt.Errorf("cleanup DELETE %s returned unexpected %d", oid, status))
			}
		}
	}

	var runErr error
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = fmt.Errorf("%v", rec)
			}
			cleanup()
		}()

		waitFor("all five services ready", ready)
		_, initialResp := mustCall(http.MethodGet, "/api/v1/objects", nil, "")
		initial := initialResp.(map[string]any)["objects"]

		data := make([]byte, 256*7813) // 2,000,128 bytes, three chunks
		for i := range data {
			data[i] = byte(i % 256)
		}
		obj := upload(data)
		oid := obj["object_id"].(string)
		created = append(created, oid)
		objURL := "/api/v1/objects/" + oid

		var sizes []int64
		for _, c := range obj["chunks"].([]any) {
			sz, _ := c.(map[string]any)["size_bytes"].(json.Number).Int64()
			sizes = append(sizes, sz)
		}
		if !reflect.DeepEqual(sizes, []int64{1_000_000, 1_000_000, 128}) {
			panic(fmt.Errorf("unexpected chunk sizes: %v", sizes))
		}
		getStatus, getMeta := mustCall(http.MethodGet, objURL+"/metadata", nil, "")
		if getStatus != 200 || !jsonEqual(getMeta, obj) {
			panic("GET metadata mismatch")
		}
		copies := snapshot(obj)
		placementTotal := 0
		for _, s := range copies {
			placementTotal += len(s["placements"].([]any))
		}
		if placementTotal != 6 {
			panic(fmt.Errorf("expected 6 placements, got %d", placementTotal))
		}

		updStatus, updRaw := mustCall(http.MethodPatch, objURL+"/metadata", map[string]any{
			"version":  1,
			"new":      []any{false, map[string]any{"x": 1.25}},
			"checksum": "custom only",
		}, "")
		if updStatus != 200 {
			panic(fmt.Errorf("PATCH failed: %d", updStatus))
		}
		patched := updRaw.(map[string]any)
		if !jsonEqual(patched["custom_metadata"].(map[string]any)["keep"], obj["custom_metadata"].(map[string]any)["keep"]) {
			panic("keep custom_metadata changed")
		}
		if v, _ := patched["custom_metadata"].(map[string]any)["version"].(json.Number).Int64(); v != 1 {
			panic("version not updated")
		}
		rev, _ := patched["metadata_revision"].(json.Number).Int64()
		if rev != 2 || patched["modified_at"].(string) <= obj["modified_at"].(string) {
			panic("metadata_revision or modified_at invalid")
		}
		for k, v := range obj {
			if k == "custom_metadata" || k == "metadata_revision" || k == "modified_at" {
				continue
			}
			if !jsonEqual(v, patched[k]) {
				panic(fmt.Errorf("field %s changed on patch", k))
			}
		}

		sem := make(chan struct{}, 6)
		var wg sync.WaitGroup
		type patchResult struct {
			status int
			rev    int64
		}
		patchResults := make([]patchResult, 12)
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				st, body := mustCall(http.MethodPatch, objURL+"/metadata", map[string]any{strconv.Itoa(idx): idx}, "")
				r, _ := body.(map[string]any)["metadata_revision"].(json.Number).Int64()
				patchResults[idx] = patchResult{status: st, rev: r}
			}(i)
		}
		wg.Wait()
		var revs []int
		for _, pr := range patchResults {
			if pr.status != 200 {
				panic(fmt.Errorf("concurrent patch returned %d", pr.status))
			}
			revs = append(revs, int(pr.rev))
		}
		sort.Ints(revs)
		wantRevs := []int{3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
		if !reflect.DeepEqual(revs, wantRevs) {
			panic(fmt.Errorf("concurrent patch revisions=%v want %v", revs, wantRevs))
		}
		_, finalRaw := mustCall(http.MethodGet, objURL+"/metadata", nil, "")
		finalCustom := finalRaw.(map[string]any)["custom_metadata"].(map[string]any)
		for i := 0; i < 12; i++ {
			v, _ := finalCustom[strconv.Itoa(i)].(json.Number).Int64()
			if v != int64(i) {
				panic(fmt.Errorf("missing concurrent key %d", i))
			}
		}
		if !jsonEqual(snapshot(obj), copies) {
			panic("snapshot changed on PATCH")
		}
		dlSt, dlBytes := mustCall(http.MethodGet, objURL, nil, "")
		if dlSt != 200 || !bytes.Equal(dlBytes.([]byte), data) {
			panic("download mismatch")
		}
		_, listResp := mustCall(http.MethodGet, "/api/v1/objects", nil, "")
		inList := false
		for _, item := range listResp.(map[string]any)["objects"].([]any) {
			if item.(map[string]any)["object_id"] == oid {
				inList = true
				break
			}
		}
		if !inList {
			panic("object not in list")
		}

		badCases := []struct {
			method string
			path   string
			body   any
		}{
			{http.MethodGet, "/api/v1/objects/bad/metadata", nil},
			{http.MethodDelete, "/api/v1/objects/bad", nil},
			{http.MethodPatch, objURL + "/metadata", []byte("[]")},
			{http.MethodPost, "/api/v1/objects", []byte("bad")},
		}
		for _, bc := range badCases {
			st, _ := mustCall(bc.method, bc.path, bc.body, "application/json")
			if st != 400 {
				panic(fmt.Errorf("expected 400 for %s %s, got %d", bc.method, bc.path, st))
			}
		}

		empty := upload([]byte{})
		emptyID := empty["object_id"].(string)
		created = append(created, emptyID)
		if len(empty["chunks"].([]any)) != 0 || empty["checksum"].(map[string]any)["value"] != common.EmptySHA256 {
			panic("empty object upload mismatch")
		}
		if st, _ := mustCall(http.MethodPatch, "/api/v1/objects/"+emptyID+"/metadata", map[string]any{"empty": true}, ""); st != 200 {
			panic("empty patch failed")
		}
		if st, b := mustCall(http.MethodGet, "/api/v1/objects/"+emptyID, nil, ""); st != 200 || len(b.([]byte)) != 0 {
			panic("empty download failed")
		}
		if st, b := mustCall(http.MethodDelete, "/api/v1/objects/"+emptyID, nil, ""); st != 204 || len(b.([]byte)) != 0 {
			panic("empty delete failed")
		}
		assertHidden(emptyID)
		if st, _ := mustCall(http.MethodDelete, "/api/v1/objects/"+emptyID, nil, ""); st != 404 {
			panic("second empty delete expected 404")
		}
		for _, s := range snapshot(empty) {
			cc, _ := s["tombstones"].([]any)[0].(map[string]any)["cleanup_complete"].(json.Number).Int64()
			if cc != 1 {
				panic("empty tombstone cleanup_complete != 1")
			}
		}

		result["metadata_patch_list_empty_errors"] = "passed"
		result["patch_chunk_writes"] = 0
		result["size_bytes"] = len(data)
		result["sha256"] = common.HexSHA256(data)
		result["object_id"] = oid

		firstChunk := obj["chunks"].([]any)[0].(map[string]any)
		firstChunkID := firstChunk["chunk_id"].(string)
		location := firstChunk["locations"].([]any)[0].(string)
		var op map[string]any
		for _, candidate := range copies[location]["operations"].([]any) {
			cm := candidate.(map[string]any)
			if cm["chunk_id"] == firstChunkID {
				op = cm
				break
			}
		}
		if op == nil {
			panic("original PUT operation not found in snapshot")
		}

		mustCompose(nil, "stop", "worker4")
		st, pendingRaw := mustCall(http.MethodDelete, objURL, nil, "")
		if st != 503 || pendingRaw.(map[string]any)["error"].(map[string]any)["code"] != "deletion_pending" {
			panic(fmt.Errorf("expected 503 deletion_pending, got %d %v", st, pendingRaw))
		}
		assertHidden(oid)
		st, pendingRaw = mustCall(http.MethodDelete, objURL, nil, "")
		if st != 503 || pendingRaw.(map[string]any)["error"].(map[string]any)["code"] != "deletion_pending" {
			panic(fmt.Errorf("expected 503 deletion_pending on retry, got %d %v", st, pendingRaw))
		}

		survivorBytes := []byte("A4 survivor bytes")
		survivor := upload(survivorBytes)
		survivorID := survivor["object_id"].(string)
		created = append(created, survivorID)
		survivorURL := "/api/v1/objects/" + survivorID
		st, survRaw := mustCall(http.MethodPatch, survivorURL+"/metadata", map[string]any{
			"survives": map[string]any{"restart": true},
		}, "")
		if st != 200 {
			panic(fmt.Errorf("survivor patch failed: %d %v", st, survRaw))
		}
		survivor = survRaw.(map[string]any)
		if !jsonEqual(survivor["custom_metadata"].(map[string]any)["survives"], map[string]any{"restart": true}) {
			panic("survivor custom_metadata mismatch")
		}

		_, readyBefore := mustCall(http.MethodGet, "/health/ready", nil, "")
		beforeRestart, _ := readyBefore.(map[string]any)["controller_epoch"].(json.Number).Int64()

		intent := inside("controller", "tombstone-intent", nil, oid)
		mustCompose(nil, "stop", "controller")
		worker4Container := strings.TrimSpace(mustCompose(nil, "ps", "-a", "-q", "worker4"))
		if out, err := exec.Command("docker", "start", worker4Container).CombinedOutput(); err != nil {
			panic(fmt.Errorf("docker start worker4 failed: %w: %s", err, string(out)))
		}
		inside("worker4", "fire-forget-tombstone", intent)

		chunkIDList := make([]string, len(obj["chunks"].([]any)))
		for i, c := range obj["chunks"].([]any) {
			chunkIDList[i] = c.(map[string]any)["chunk_id"].(string)
		}
		waitFor("worker4 applies cleanup without controller acknowledgement", func() (bool, error) {
			snap := inside("worker4", "a4-snapshot", map[string]any{
				"object_id": oid,
				"chunks":    chunkIDList,
			})
			ts := snap["tombstones"].([]any)
			if len(ts) == 0 {
				return false, nil
			}
			cc, _ := ts[0].(map[string]any)["cleanup_complete"].(json.Number).Int64()
			return cc == 1, nil
		})

		mustCompose(nil, "start", "controller")
		waitFor("controller restart readiness", func() (bool, error) {
			st, _, err := call(http.MethodGet, "/health/ready", nil, "")
			return st == 200, err
		})
		_, readyAfter := mustCall(http.MethodGet, "/health/ready", nil, "")
		afterRestart, _ := readyAfter.(map[string]any)["controller_epoch"].(json.Number).Int64()
		if afterRestart <= beforeRestart {
			panic(fmt.Errorf("controller_epoch did not advance: before=%d after=%d", beforeRestart, afterRestart))
		}
		assertHidden(oid)
		waitFor("worker4 rejoins and all services report ready", ready)
		assertSurvivorRecovered(survivor, survivorURL, survivorBytes)

		if st, b := mustCall(http.MethodDelete, survivorURL, nil, ""); st != 204 || len(b.([]byte)) != 0 {
			panic("delete survivor failed")
		}
		if st, _ := mustCall(http.MethodDelete, objURL, nil, ""); st != 404 {
			panic("expected 404 for pending deleted object after maintenance")
		}

		completed := snapshot(obj)
		for _, w := range workers {
			s := completed[w]
			ts := s["tombstones"].([]any)
			if len(ts) == 0 {
				panic(fmt.Errorf("missing tombstone on %s", w))
			}
			cc, _ := ts[0].(map[string]any)["cleanup_complete"].(json.Number).Int64()
			if cc != 1 {
				panic(fmt.Errorf("cleanup_complete != 1 on %s", w))
			}
			for _, p := range s["placements"].([]any) {
				if p.(map[string]any)["state"] != "retired" {
					panic(fmt.Errorf("placement not retired on %s: %v", w, p))
				}
			}
			if len(s["files"].(map[string]any)) != 0 {
				panic(fmt.Errorf("leftover files on %s: %v", w, s["files"]))
			}
		}
		w4Epoch, _ := completed["worker4"]["tombstones"].([]any)[0].(map[string]any)["controller_epoch"].(json.Number).Int64()
		if w4Epoch != afterRestart {
			panic(fmt.Errorf("worker4 tombstone controller_epoch=%d want %d", w4Epoch, afterRestart))
		}

		replayHeaders := map[string]string{
			"X-Object-ID":          oid,
			"X-Object-Generation":  obj["generation"].(string),
			"X-Operation-ID":       op["operation_id"].(string),
			"X-Controller-Epoch":   fmt.Sprintf("%v", op["controller_epoch"]),
			"X-Operation-Sequence": fmt.Sprintf("%v", op["operation_sequence"]),
			"X-Chunk-SHA256":       firstChunk["sha256"].(string),
			"X-Chunk-Length":       fmt.Sprintf("%v", firstChunk["size_bytes"]),
			"Content-Type":         "application/octet-stream",
		}
		b64 := base64.StdEncoding.EncodeToString(data[:1_000_000])
		replay, err := workerHTTP(location, "/internal/chunks/"+firstChunkID, http.MethodPut, replayHeaders, &b64)
		if err != nil {
			panic(err)
		}
		replayStatus, _ := replay["status"].(json.Number).Int64()
		if replayStatus != 409 {
			panic(fmt.Errorf("expected 409 on delayed PUT replay, got %d", replayStatus))
		}
		assertHidden(oid)
		_, afterList := mustCall(http.MethodGet, "/api/v1/objects", nil, "")
		if !jsonEqual(afterList.(map[string]any)["objects"], initial) {
			panic("objects list not restored to initial")
		}

		result["offline_deletion_pending"] = "passed"
		result["pending_retry"] = "passed"
		result["restart_during_pending_cleanup"] = "passed"
		result["lost_cleanup_acknowledgement"] = "passed"
		result["patched_survivor_after_restart"] = "passed"
		result["all_four_durable_tombstones"] = "passed"
		result["delayed_put_status"] = replayStatus
		result["controller_epochs"] = []int64{beforeRestart, afterRestart}
		result["existing_objects_preserved"] = len(initial.([]any))
		fmt.Println(common.PrettyJSON(result))
	}()
	return runErr
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
