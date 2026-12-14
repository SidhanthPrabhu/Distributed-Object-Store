package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

func TestC2ObjectLifecycle(t *testing.T) {
	baseURL := os.Getenv("OBJECT_STORE_C2_TEST_URL")
	if baseURL == "" {
		t.Skip("Set OBJECT_STORE_C2_TEST_URL to test a disposable deployment with A4")
	}

	cli := func(args ...string) map[string]any {
		t.Helper()
		var stdout, stderr bytes.Buffer
		fullArgs := append([]string{"--url", baseURL}, args...)
		code := Run(fullArgs, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("cli %v failed (exit %d): %s", args, code, stderr.String())
		}
		dec := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
		dec.UseNumber()
		var out map[string]any
		if err := dec.Decode(&out); err != nil {
			t.Fatalf("decode cli output %q: %v", stdout.String(), err)
		}
		return out
	}

	// Fail before creating a test object if the required A4 list route is absent.
	cli("health")
	cli("list")

	data := make([]byte, 1_000_123)
	_, _ = rand.New(rand.NewSource(838)).Read(data)
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	dir := t.TempDir()
	source := filepath.Join(dir, "c2-"+uuid.NewString()+".bin")
	if err := os.WriteFile(source, data, 0o600); err != nil {
		t.Fatal(err)
	}

	uploaded := cli("upload", source, "--metadata", `{"course":"CS838","keep":"original"}`)
	objectID, _ := uploaded["object_id"].(string)
	if objectID == "" {
		t.Fatalf("missing object_id in upload response: %v", uploaded)
	}
	objectPath := "/api/v1/objects/" + objectID
	trimmedURL := strings.TrimRight(baseURL, "/")

	httpClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{Proxy: nil},
	}
	deleted := false
	defer func() {
		if !deleted {
			req, err := http.NewRequest(http.MethodDelete, trimmedURL+objectPath, nil)
			if err == nil {
				if resp, err := httpClient.Do(req); err == nil {
					_ = resp.Body.Close()
				}
			}
		}
	}()

	before := cli("metadata", objectID)
	if !reflect.DeepEqual(before, uploaded) {
		t.Fatalf("metadata != uploaded:\ngot:  %#v\nwant: %#v", before, uploaded)
	}
	checksumMap := before["checksum"].(map[string]any)
	if checksumMap["value"] != digest {
		t.Fatalf("checksum mismatch: got %v want %s", checksumMap["value"], digest)
	}
	chunks := before["chunks"].([]any)
	if len(chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(chunks))
	}
	wantSizes := []int64{1_000_000, 123}
	for i, c := range chunks {
		cm := c.(map[string]any)
		sz, _ := cm["size_bytes"].(json.Number).Int64()
		if sz != wantSizes[i] {
			t.Fatalf("chunk %d size=%d want %d", i, sz, wantSizes[i])
		}
		locs := cm["locations"].([]any)
		distinct := map[string]bool{}
		for _, l := range locs {
			distinct[l.(string)] = true
		}
		if len(distinct) != 2 {
			t.Fatalf("chunk %d expected 2 distinct locations, got %v", i, locs)
		}
	}
	inspected := cli("inspect", objectID)
	if !reflect.DeepEqual(inspected["chunks"], before["chunks"]) {
		t.Fatalf("inspect chunks != before chunks")
	}
	listResp := cli("list")
	found := false
	for _, item := range listResp["objects"].([]any) {
		if item.(map[string]any)["object_id"] == objectID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("uploaded object %s not found in list", objectID)
	}

	after := cli("patch", objectID, `{"course":"Cloud Computing","reviewed":true}`)
	wantCustom := map[string]any{"course": "Cloud Computing", "keep": "original", "reviewed": true}
	if !reflect.DeepEqual(after["custom_metadata"], wantCustom) {
		t.Fatalf("custom_metadata=%#v want %#v", after["custom_metadata"], wantCustom)
	}
	beforeRev, _ := before["metadata_revision"].(json.Number).Int64()
	afterRev, _ := after["metadata_revision"].(json.Number).Int64()
	if afterRev != beforeRev+1 {
		t.Fatalf("metadata_revision=%d want %d", afterRev, beforeRev+1)
	}
	for _, field := range []string{"object_id", "generation", "created_at", "size_bytes", "checksum", "chunks"} {
		if !reflect.DeepEqual(after[field], before[field]) {
			t.Fatalf("field %s changed on patch: before=%#v after=%#v", field, before[field], after[field])
		}
	}
	if !reflect.DeepEqual(cli("metadata", objectID), after) {
		t.Fatalf("metadata after patch did not match patch response")
	}

	output := filepath.Join(dir, "copy.bin")
	dl := cli("download", objectID, output, "--sha256", digest)
	if dl["sha256"] != digest {
		t.Fatalf("download sha256=%v want %s", dl["sha256"], digest)
	}
	downloadedBytes, err := os.ReadFile(output)
	if err != nil || !bytes.Equal(downloadedBytes, data) {
		t.Fatalf("downloaded bytes mismatch: err=%v len=%d", err, len(downloadedBytes))
	}

	patchReq, err := http.NewRequest(http.MethodPatch, trimmedURL+objectPath+"/metadata", strings.NewReader("[]"))
	if err != nil {
		t.Fatal(err)
	}
	patchReq.Header.Set("Content-Type", "application/json")
	invalidResp, err := httpClient.Do(patchReq)
	if err != nil {
		t.Fatal(err)
	}
	invalidBody, _ := io.ReadAll(invalidResp.Body)
	_ = invalidResp.Body.Close()
	if invalidResp.StatusCode != 400 {
		t.Fatalf("expected 400 on array patch, got %d", invalidResp.StatusCode)
	}
	var env common.ErrorEnvelope
	if err := common.DecodeModel(invalidBody, &env); err != nil || env.Error.Code == "" {
		t.Fatalf("invalid error envelope on 400: %v body=%s", err, invalidBody)
	}

	delRes := cli("delete", objectID)
	if delRes["deleted"] != true {
		t.Fatalf("expected deleted=true, got %v", delRes)
	}
	deleted = true

	for _, route := range []string{objectPath, objectPath + "/metadata"} {
		resp, err := httpClient.Get(trimmedURL + route)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 404 {
			t.Fatalf("GET %s expected 404, got %d", route, resp.StatusCode)
		}
		var env404 common.ErrorEnvelope
		if err := common.DecodeModel(body, &env404); err != nil || env404.Error.Code == "" {
			t.Fatalf("invalid error envelope on 404: %v body=%s", err, body)
		}
	}

	for _, item := range cli("list")["objects"].([]any) {
		if item.(map[string]any)["object_id"] == objectID {
			t.Fatalf("deleted object %s still in list", objectID)
		}
	}
}
