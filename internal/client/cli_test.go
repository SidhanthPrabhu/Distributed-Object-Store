package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
)

var (
	testData   = []byte("\x00binary data\xff")
	testDigest = func() string {
		h := sha256.Sum256(testData)
		return hex.EncodeToString(h[:])
	}()
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func jsonHTTPResponse(status int, body any, headers ...string) *http.Response {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	h := http.Header{}
	if body != nil {
		h.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Set(headers[i], headers[i+1])
	}
	return &http.Response{
		StatusCode:    status,
		Status:        strconv.Itoa(status) + " " + http.StatusText(status),
		Header:        h,
		ContentLength: int64(len(raw)),
		Body:          io.NopCloser(bytes.NewReader(raw)),
	}
}

func sampleManifest() map[string]any {
	now := "2026-11-10T10:00:00.000000Z"
	return map[string]any{
		"object_id":         uuid.NewString(),
		"generation":        uuid.NewString(),
		"name":              "sample.bin",
		"size_bytes":        len(testData),
		"content_type":      "application/octet-stream",
		"created_at":        now,
		"modified_at":       now,
		"checksum":          map[string]any{"algorithm": "sha256", "value": testDigest},
		"chunk_size_bytes":  1_000_000,
		"chunk_count":       1,
		"metadata_revision": 1,
		"custom_metadata":   map[string]any{"course": "CS838"},
		"chunks": []any{
			map[string]any{
				"chunk_id":   uuid.NewString(),
				"ordinal":    0,
				"size_bytes": len(testData),
				"sha256":     testDigest,
				"locations":  []any{"worker1", "worker2"},
			},
		},
	}
}

func mustJSONEqual(t *testing.T, gotRaw string, want any) {
	t.Helper()
	wantBytes, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal want: %v", err)
	}
	var gotVal, wantVal any
	decGot := json.NewDecoder(strings.NewReader(gotRaw))
	decGot.UseNumber()
	if err := decGot.Decode(&gotVal); err != nil {
		t.Fatalf("decode got %q: %v", gotRaw, err)
	}
	decWant := json.NewDecoder(bytes.NewReader(wantBytes))
	decWant.UseNumber()
	if err := decWant.Decode(&wantVal); err != nil {
		t.Fatalf("decode want: %v", err)
	}
	if !reflect.DeepEqual(gotVal, wantVal) {
		t.Fatalf("JSON mismatch:\ngot:  %#v\nwant: %#v", gotVal, wantVal)
	}
}

func TestUploadSendsBinaryMultipartAndMetadata(t *testing.T) {
	manifest := sampleManifest()
	dir := t.TempDir()
	source := filepath.Join(dir, manifest["name"].(string))
	if err := os.WriteFile(source, testData, 0o600); err != nil {
		t.Fatal(err)
	}

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPost || req.URL.Path != "/api/v1/objects" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		ct := req.Header.Get("Content-Type")
		mediaType, params, err := mime.ParseMediaType(ct)
		if err != nil || mediaType != "multipart/form-data" {
			t.Fatalf("unexpected content-type %q: %v", ct, err)
		}
		rawBody, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		mr := multipart.NewReader(bytes.NewReader(rawBody), params["boundary"])
		parts := map[string][]byte{}
		var fileName string
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(part)
			if err != nil {
				t.Fatal(err)
			}
			parts[part.FormName()] = b
			if part.FormName() == "file" {
				fileName = part.FileName()
			}
		}
		if fileName != "sample.bin" || !bytes.Equal(parts["file"], testData) {
			t.Fatalf("unexpected file part: name=%q data=%x", fileName, parts["file"])
		}
		var meta map[string]any
		if err := json.Unmarshal(parts["metadata"], &meta); err != nil || meta["course"] != "CS838" {
			t.Fatalf("unexpected metadata part %q: %v", parts["metadata"], err)
		}
		return jsonHTTPResponse(201, manifest), nil
	})

	var stdout, stderr bytes.Buffer
	code := Run([]string{"upload", source, "--metadata", `{"course":"CS838"}`}, rt, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr.String())
	}
	mustJSONEqual(t, stdout.String(), manifest)
}

func TestDownloadChecksHashAndPreservesExistingFile(t *testing.T) {
	manifest := sampleManifest()
	objectID := manifest["object_id"].(string)
	dir := t.TempDir()
	output := filepath.Join(dir, "copy.bin")

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet || req.URL.Path != "/api/v1/objects/"+objectID {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		if req.Header.Get("Accept-Encoding") != "identity" {
			t.Fatalf("expected Accept-Encoding: identity, got %q", req.Header.Get("Accept-Encoding"))
		}
		return &http.Response{
			StatusCode: 200,
			Status:     "200 OK",
			Header:     http.Header{"Content-Length": {strconv.Itoa(len(testData))}},
			Body:       io.NopCloser(bytes.NewReader(testData)),
		}, nil
	})

	args := []string{"download", objectID, output, "--sha256", strings.ToUpper(testDigest)}
	var stdout, stderr bytes.Buffer
	if code := Run(args, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr.String())
	}
	gotBytes, err := os.ReadFile(output)
	if err != nil || !bytes.Equal(gotBytes, testData) {
		t.Fatalf("output content mismatch: err=%v data=%x", err, gotBytes)
	}
	mustJSONEqual(t, stdout.String(), map[string]any{
		"path":       output,
		"size_bytes": len(testData),
		"sha256":     testDigest,
	})

	if err := os.WriteFile(output, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(args, rt, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1, got %d", code)
	}
	if !strings.Contains(stderr.String(), "already exists") {
		t.Fatalf("expected already exists in stderr, got %q", stderr.String())
	}
	kept, _ := os.ReadFile(output)
	if string(kept) != "keep me" {
		t.Fatalf("existing file overwritten: %q", kept)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != "copy.bin" {
		t.Fatalf("unexpected directory entries: %v", entries)
	}
}

func TestInvalidDownloadLeavesNoOutput(t *testing.T) {
	manifest := sampleManifest()
	objectID := manifest["object_id"].(string)
	cases := []struct {
		name    string
		size    int
		digest  string
		message string
	}{
		{"too_small_body", len(testData) + 1, testDigest, "Content-Length"},
		{"too_large_body", len(testData) - 1, testDigest, "Content-Length"},
		{"wrong_sha256", len(testData), strings.Repeat("0", 64), "SHA-256"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			output := filepath.Join(dir, "copy.bin")
			rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: 200,
					Status:     "200 OK",
					Header:     http.Header{"Content-Length": {strconv.Itoa(tc.size)}},
					Body:       io.NopCloser(bytes.NewReader(testData)),
				}, nil
			})
			var stdout, stderr bytes.Buffer
			code := Run([]string{"download", objectID, output, "--sha256", tc.digest}, rt, &stdout, &stderr)
			if code != 1 {
				t.Fatalf("expected exit 1, got %d", code)
			}
			if !strings.Contains(stderr.String(), tc.message) {
				t.Fatalf("expected %q in stderr, got %q", tc.message, stderr.String())
			}
			entries, _ := os.ReadDir(dir)
			if len(entries) != 0 {
				t.Fatalf("expected no output files, got %v", entries)
			}
		})
	}
}

func TestDownloadExtractsDiagnosticsHeaders(t *testing.T) {
	manifest := sampleManifest()
	objectID := manifest["object_id"].(string)
	dir := t.TempDir()
	output := filepath.Join(dir, "copy.bin")

	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		h := http.Header{
			"Content-Length":                 {strconv.Itoa(len(testData))},
			"X-Download-Used-Repaired-Chunk": {"true"},
			"X-Download-Summary":             {"Used repaired copy"},
			"X-Download-Log-ID":              {"42"},
			"X-Download-Chunk-Sources":       {`[{"worker":"worker1"}]`},
		}
		return &http.Response{
			StatusCode: 200,
			Status:     "200 OK",
			Header:     h,
			Body:       io.NopCloser(bytes.NewReader(testData)),
		}, nil
	})

	var stdout, stderr bytes.Buffer
	code := Run([]string{"download", objectID, output}, rt, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr.String())
	}
	mustJSONEqual(t, stdout.String(), map[string]any{
		"path":                 output,
		"size_bytes":           len(testData),
		"sha256":               testDigest,
		"used_repaired_chunks": true,
		"message":              "Used repaired copy",
		"download_log_id":      42,
		"chunk_sources":        []any{map[string]any{"worker": "worker1"}},
	})
}

func TestListMetadataPatchAndInspectionUsePublicRoutes(t *testing.T) {
	manifest := sampleManifest()
	objectID := manifest["object_id"].(string)
	objectPath := "/api/v1/objects/" + objectID
	listing := map[string]any{
		"objects": []any{
			map[string]any{
				"object_id":    manifest["object_id"],
				"name":         manifest["name"],
				"size_bytes":   manifest["size_bytes"],
				"content_type": manifest["content_type"],
			},
		},
	}
	updated := map[string]any{}
	for k, v := range manifest {
		updated[k] = v
	}
	updated["custom_metadata"] = map[string]any{"course": "CS838", "reviewed": true}
	updated["metadata_revision"] = 2

	health := map[string]any{"status": "ready", "controller_epoch": 1}
	status := map[string]any{"workers": []any{}, "replication_deficits": []any{}, "repairs": []any{}}

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/objects":
			return jsonHTTPResponse(200, listing), nil
		case req.Method == http.MethodGet && req.URL.Path == "/health/ready":
			return jsonHTTPResponse(200, health), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/admin/status":
			return jsonHTTPResponse(200, status), nil
		case req.Method == http.MethodGet && req.URL.Path == objectPath+"/metadata":
			return jsonHTTPResponse(200, manifest), nil
		case req.Method == http.MethodPatch && req.URL.Path == objectPath+"/metadata":
			raw, _ := io.ReadAll(req.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil || body["reviewed"] != true {
				t.Fatalf("unexpected patch body %q", raw)
			}
			return jsonHTTPResponse(200, updated), nil
		case req.Method == http.MethodDelete && req.URL.Path == objectPath:
			return jsonHTTPResponse(204, nil), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
			return nil, nil
		}
	})

	commands := []struct {
		args     []string
		expected any
	}{
		{[]string{"list"}, listing},
		{[]string{"metadata", objectID}, manifest},
		{[]string{"patch", objectID, `{"reviewed":true}`}, updated},
		{[]string{"inspect", objectID}, map[string]any{
			"object_id":   manifest["object_id"],
			"name":        manifest["name"],
			"checksum":    manifest["checksum"],
			"chunk_count": manifest["chunk_count"],
			"chunks":      manifest["chunks"],
		}},
		{[]string{"health"}, health},
		{[]string{"status"}, status},
		{[]string{"delete", objectID}, map[string]any{"object_id": objectID, "deleted": true}},
	}

	for _, tc := range commands {
		var stdout, stderr bytes.Buffer
		if code := Run(tc.args, rt, &stdout, &stderr); code != 0 {
			t.Fatalf("args=%v exit=%d stderr=%s", tc.args, code, stderr.String())
		}
		mustJSONEqual(t, stdout.String(), tc.expected)
	}
}

func TestPendingDeleteReportsErrorAndRequestID(t *testing.T) {
	manifest := sampleManifest()
	requestID := uuid.NewString()
	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return jsonHTTPResponse(503, map[string]any{
			"error": map[string]any{
				"code":       "deletion_pending",
				"message":    "Waiting for all workers",
				"request_id": requestID,
			},
		}), nil
	})
	var stdout, stderr bytes.Buffer
	code := Run([]string{"delete", manifest["object_id"].(string)}, rt, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit 1, got %d", code)
	}
	if stdout.String() != "" {
		t.Fatalf("expected empty stdout, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "503 deletion_pending") || !strings.Contains(stderr.String(), requestID) {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestNonObjectOrNonFiniteMetadataIsRejectedBeforeRequests(t *testing.T) {
	objectID := uuid.NewString()
	for _, meta := range []string{"[]", `{"bad":NaN}`, `{"bad":1e999}`} {
		t.Run(meta, func(t *testing.T) {
			called := false
			rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
				called = true
				return nil, nil
			})
			var stdout, stderr bytes.Buffer
			code := Run([]string{"patch", objectID, meta}, rt, &stdout, &stderr)
			if code != 2 {
				t.Fatalf("expected exit 2, got %d (stderr=%s)", code, stderr.String())
			}
			if called {
				t.Fatal("HTTP request should not be made on invalid metadata")
			}
		})
	}
}

func TestFlagsBeforeAndAfterPositionalsAndHelp(t *testing.T) {
	manifest := sampleManifest()
	objectID := manifest["object_id"].(string)
	dir := t.TempDir()
	source := filepath.Join(dir, "sample.bin")
	if err := os.WriteFile(source, testData, 0o600); err != nil {
		t.Fatal(err)
	}

	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPost && req.URL.Path == "/api/v1/objects":
			return jsonHTTPResponse(201, manifest), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/admin/logs":
			q := req.URL.Query()
			if q.Get("limit") != "5" || q.Get("worker_id") != "worker1" || q.Get("include_workers") != "true" {
				t.Fatalf("unexpected logs query: %v", q)
			}
			return jsonHTTPResponse(200, map[string]any{"logs": []any{}}), nil
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/admin/repairs":
			q := req.URL.Query()
			if q.Get("limit") != "10" || q.Get("worker_id") != "worker2" {
				t.Fatalf("unexpected repairs query: %v", q)
			}
			return jsonHTTPResponse(200, map[string]any{"repairs": []any{}}), nil
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
			return nil, nil
		}
	})

	var stdout, stderr bytes.Buffer
	if code := Run([]string{"--help"}, rt, &stdout, &stderr); code != 0 || stdout.Len() == 0 {
		t.Fatalf("global --help failed: code=%d", code)
	}
	stdout.Reset()
	if code := Run([]string{"upload", "-h"}, rt, &stdout, &stderr); code != 0 || stdout.Len() == 0 {
		t.Fatalf("subcommand -h failed: code=%d", code)
	}
	stdout.Reset()
	if code := Run([]string{"--url", "http://127.0.0.1:9000", "--timeout", "5", "upload", "--metadata", `{"a":1}`, source}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("upload with flag before positional failed: code=%d stderr=%s", code, stderr.String())
	}
	stdout.Reset()
	if code := Run([]string{"logs", "--limit", "5", "--worker", "worker1", "--include-workers", "--format", "text"}, rt, &stdout, &stderr); code != 0 || strings.TrimSpace(stdout.String()) != "No log entries found." {
		t.Fatalf("logs text failed: code=%d out=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	stdout.Reset()
	if code := Run([]string{"repairs", "--limit=10", "--worker=worker2", "--format=json"}, rt, &stdout, &stderr); code != 0 {
		t.Fatalf("repairs json failed: code=%d stderr=%q", code, stderr.String())
	}
	mustJSONEqual(t, stdout.String(), map[string]any{"repairs": []any{}})

	for _, bad := range [][]string{
		{},
		{"unknown"},
		{"--url", "http://user:pass@127.0.0.1:8000", "list"},
		{"--url", "http://127.0.0.1:8000/sub", "list"},
		{"--timeout", "0", "list"},
		{"--timeout", "nan", "list"},
		{"download", objectID, filepath.Join(dir, "out"), "--sha256", "xyz"},
		{"metadata", "not-a-uuid"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := Run(bad, rt, &stdout, &stderr); code != 2 {
			t.Fatalf("args=%v expected exit 2, got %d", bad, code)
		}
	}
}
