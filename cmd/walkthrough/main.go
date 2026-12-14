// Run the six course demonstrations against a disposable local Compose project.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

var allWorkers = common.WorkerIDs[:]

const (
	objectsPath = "/api/v1/objects"
	statusPath  = "/api/v1/admin/status"
)

type snapshotEntry struct {
	Sequence int64  `json:"sequence"`
	State    string `json:"state"`
	Digest   string `json:"digest"`
}

func compose(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker compose %v failed: %w: %s", args, err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

func mustCompose(args ...string) string {
	out, err := compose(args...)
	if err != nil {
		panic(err)
	}
	return out
}

func until(label string, timeout time.Duration, check func() (bool, error)) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok, err := check()
		if err == nil && ok {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	panic(fmt.Errorf("Timed out waiting for %s", label))
}

func snapshot(objectID string, workers ...string) map[string]map[string]snapshotEntry {
	out := make(map[string]map[string]snapshotEntry, len(workers))
	for _, w := range workers {
		raw := mustCompose("exec", "-T", w, "/usr/local/bin/inspect-db", "worker-snapshot", objectID)
		var m map[string]snapshotEntry
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			panic(fmt.Errorf("decode snapshot for %s: %w (%s)", w, err, raw))
		}
		out[w] = m
	}
	return out
}

func assertCopies(obj map[string]any, copies map[string]map[string]snapshotEntry) {
	chunks := obj["chunks"].([]any)
	for _, rawChunk := range chunks {
		chunk := rawChunk.(map[string]any)
		cid := chunk["chunk_id"].(string)
		expectedSHA := chunk["sha256"].(string)

		actual := map[string]bool{}
		for w, records := range copies {
			if _, ok := records[cid]; ok {
				actual[w] = true
			}
		}
		assigned := map[string]bool{}
		for _, loc := range chunk["locations"].([]any) {
			w := loc.(string)
			if _, inCopies := copies[w]; inCopies {
				assigned[w] = true
			}
		}
		if !reflect.DeepEqual(actual, assigned) || len(actual) != 2 {
			panic(fmt.Errorf("replica set mismatch for chunk %s: actual=%v assigned=%v", cid, actual, assigned))
		}
		for w := range actual {
			if copies[w][cid].Digest != expectedSHA {
				panic(fmt.Errorf("digest mismatch on %s for chunk %s: got %s want %s",
					w, cid, copies[w][cid].Digest, expectedSHA))
			}
		}
	}
}

func doRequest(httpClient *http.Client, method, fullURL string, body io.Reader, contentType string) (int, []byte, error) {
	req, err := http.NewRequest(method, fullURL, body)
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func decodeJSON(raw []byte) map[string]any {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		panic(fmt.Errorf("decode JSON: %w (%s)", err, string(raw)))
	}
	return m
}

func checkedJSON(httpClient *http.Client, method, fullURL string, body io.Reader, contentType string, expected int) map[string]any {
	status, raw, err := doRequest(httpClient, method, fullURL, body, contentType)
	if err != nil {
		panic(err)
	}
	if status != expected {
		limit := len(raw)
		if limit > 500 {
			limit = 500
		}
		panic(fmt.Errorf("%s %s status=%d expected=%d body=%s", method, fullURL, status, expected, string(raw[:limit])))
	}
	return decodeJSON(raw)
}

func upload(httpClient *http.Client, baseURL string, data []byte) map[string]any {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("metadata", `{"course":"CS838","reviewed":false}`)
	part, err := mw.CreateFormFile("file", fmt.Sprintf("course-demo-%s.bin", uuid.NewString()))
	if err != nil {
		panic(err)
	}
	if _, err := part.Write(data); err != nil {
		panic(err)
	}
	if err := mw.Close(); err != nil {
		panic(err)
	}
	return checkedJSON(httpClient, http.MethodPost, baseURL+objectsPath, &buf, mw.FormDataContentType(), http.StatusCreated)
}

func download(httpClient *http.Client, fullURL string, expected []byte) string {
	status, returned, err := doRequest(httpClient, http.MethodGet, fullURL, nil, "")
	if err != nil {
		panic(err)
	}
	if status != http.StatusOK {
		panic(fmt.Errorf("GET %s status=%d", fullURL, status))
	}
	if !bytes.Equal(returned, expected) {
		panic(fmt.Errorf("downloaded bytes mismatch: got %d want %d", len(returned), len(expected)))
	}
	return common.HexSHA256(returned)
}

func replicasSettled(httpClient *http.Client, baseURL string, chunkIDs map[string]bool, workerIDs []string, previousBoots map[string]string) (bool, error) {
	status, raw, err := doRequest(httpClient, http.MethodGet, baseURL+statusPath, nil, "")
	if err != nil {
		return false, err
	}
	if status != http.StatusOK {
		return false, nil
	}
	report := decodeJSON(raw)
	healthyBoots := map[string]string{}
	for _, item := range report["workers"].([]any) {
		w := item.(map[string]any)
		if w["state"] == "HEALTHY" {
			if boot, ok := w["boot_id"].(string); ok && boot != "" {
				healthyBoots[w["worker_id"].(string)] = boot
			}
		}
	}
	for _, w := range workerIDs {
		if healthyBoots[w] == "" {
			return false, nil
		}
	}
	for w, prevBoot := range previousBoots {
		cur := healthyBoots[w]
		if cur == "" || cur == prevBoot {
			return false, nil
		}
	}
	for _, field := range []string{"replication_deficits", "repairs"} {
		for _, item := range report[field].([]any) {
			entry := item.(map[string]any)
			if cid, ok := entry["chunk_id"].(string); ok && chunkIDs[cid] {
				return false, nil
			}
		}
	}
	return true, nil
}

func jsonEqual(a, b any) bool {
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ab, bb)
}

func run(httpClient *http.Client, baseURL string) error {
	until("four reconciled workers", 90*time.Second, func() (bool, error) {
		return replicasSettled(httpClient, baseURL, nil, allWorkers, nil)
	})
	before := checkedJSON(httpClient, http.MethodGet, baseURL+objectsPath, nil, "", http.StatusOK)

	var created []string
	stopped := map[string]bool{}
	var digest string
	var original []byte

	cleanup := func() {
		if len(stopped) > 0 {
			args := []string{"start"}
			for _, w := range append([]string{"controller"}, allWorkers...) {
				if stopped[w] {
					args = append(args, w)
				}
			}
			_, _ = compose(args...)
		}
		if len(created) > 0 {
			until("workers ready for demo cleanup", 90*time.Second, func() (bool, error) {
				return replicasSettled(httpClient, baseURL, nil, allWorkers, nil)
			})
			for _, oid := range created {
				target := oid
				until("cleanup of "+target, 90*time.Second, func() (bool, error) {
					status, _, err := doRequest(httpClient, http.MethodDelete, baseURL+objectsPath+"/"+target, nil, "")
					if err != nil {
						return false, err
					}
					return status == http.StatusNoContent || status == http.StatusNotFound, nil
				})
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

		original = make([]byte, 2_500_000)
		_, _ = rand.New(rand.NewSource(838)).Read(original)
		obj := upload(httpClient, baseURL, original)
		objectID := obj["object_id"].(string)
		created = append(created, objectID)
		objURL := baseURL + objectsPath + "/" + objectID
		metaURL := objURL + "/metadata"

		digest = download(httpClient, objURL, original)
		if digest != common.HexSHA256(original) || digest != obj["checksum"].(map[string]any)["value"] {
			panic("original SHA-256 mismatch")
		}
		fmt.Println("1. Upload/download: original SHA-256 matched")

		chunks := obj["chunks"].([]any)
		var sizes []int64
		workerSet := map[string]bool{}
		idSet := map[string]bool{}
		for _, c := range chunks {
			cm := c.(map[string]any)
			sz, _ := cm["size_bytes"].(json.Number).Int64()
			sizes = append(sizes, sz)
			idSet[cm["chunk_id"].(string)] = true
			for _, l := range cm["locations"].([]any) {
				workerSet[l.(string)] = true
			}
		}
		if !reflect.DeepEqual(sizes, []int64{1_000_000, 1_000_000, 500_000}) {
			panic(fmt.Errorf("unexpected chunk sizes: %v", sizes))
		}
		if len(workerSet) != len(allWorkers) {
			panic(fmt.Errorf("expected all four workers used, got %v", workerSet))
		}
		fmt.Println("2. Chunking: 2,500,000 bytes split over all four workers")

		copies := snapshot(objectID, allWorkers...)
		assertCopies(obj, copies)
		fmt.Println("3. Replication: six actual files, each copy matched its chunk SHA-256")

		if !jsonEqual(checkedJSON(httpClient, http.MethodGet, metaURL, nil, "", http.StatusOK), obj) {
			panic("GET metadata != upload response")
		}
		updated := checkedJSON(httpClient, http.MethodPatch, metaURL,
			strings.NewReader(`{"reviewed": true, "demo": 4}`), "application/json", http.StatusOK)
		wantCustom := map[string]any{"course": "CS838", "reviewed": true, "demo": json.Number("4")}
		if !jsonEqual(updated["custom_metadata"], wantCustom) {
			panic(fmt.Errorf("custom_metadata mismatch: %#v", updated["custom_metadata"]))
		}
		origRev, _ := obj["metadata_revision"].(json.Number).Int64()
		updRev, _ := updated["metadata_revision"].(json.Number).Int64()
		if updRev != origRev+1 {
			panic(fmt.Errorf("metadata_revision mismatch: got %d want %d", updRev, origRev+1))
		}
		for k, v := range obj {
			if k == "custom_metadata" || k == "metadata_revision" || k == "modified_at" {
				continue
			}
			if !jsonEqual(updated[k], v) {
				panic(fmt.Errorf("field %s changed on patch", k))
			}
		}
		if !reflect.DeepEqual(snapshot(objectID, allWorkers...), copies) {
			panic("snapshot changed after metadata patch")
		}
		fmt.Println("4. Metadata: merged keys with zero chunk writes")

		stopped["worker2"] = true
		mustCompose("stop", "worker2")
		if download(httpClient, objURL, original) != digest {
			panic("download digest mismatch during worker2 outage")
		}
		until("two live copies with worker2 stopped", 90*time.Second, func() (bool, error) {
			status := checkedJSON(httpClient, http.MethodGet, baseURL+statusPath, nil, "", http.StatusOK)
			wStates := map[string]string{}
			for _, item := range status["workers"].([]any) {
				w := item.(map[string]any)
				wStates[w["worker_id"].(string)] = w["state"].(string)
			}
			if wStates["worker2"] != "UNAVAILABLE" {
				return false, nil
			}
			for _, item := range status["replication_deficits"].([]any) {
				d := item.(map[string]any)
				if cid, ok := d["chunk_id"].(string); ok && idSet[cid] {
					return false, nil
				}
			}
			return true, nil
		})
		assertCopies(checkedJSON(httpClient, http.MethodGet, metaURL, nil, "", http.StatusOK),
			snapshot(objectID, "worker1", "worker3", "worker4"))

		mustCompose("start", "worker2")
		delete(stopped, "worker2")
		until("worker2 rejoin and excess retirement", 90*time.Second, func() (bool, error) {
			return replicasSettled(httpClient, baseURL, idSet, allWorkers, nil)
		})
		settledObj := checkedJSON(httpClient, http.MethodGet, metaURL, nil, "", http.StatusOK)
		assertCopies(settledObj, snapshot(objectID, allWorkers...))
		fmt.Println("5. Outage: read survived, two live copies restored, rejoin retired extras")

		firstChunk := settledObj["chunks"].([]any)[0].(map[string]any)
		cid := firstChunk["chunk_id"].(string)
		target := firstChunk["locations"].([]any)[0].(string)
		chunkSHA := firstChunk["sha256"].(string)
		baseline := snapshot(objectID, target)[target][cid]

		corruptOut := mustCompose("exec", "-T", "-e", "OBJECT_STORE_ALLOW_FAULT_INJECTION=1",
			target, "/usr/local/bin/corrupt", objectID, cid)
		damaged := decodeJSON([]byte(corruptOut))
		if damaged["corrupted_sha256"] == chunkSHA {
			panic("corruption did not alter chunk sha256")
		}
		until("cold corruption detected and repaired before download", 90*time.Second, func() (bool, error) {
			row, ok := snapshot(objectID, target)[target][cid]
			return ok && row.Sequence > baseline.Sequence && row.Digest == chunkSHA, nil
		})
		countRaw := mustCompose("exec", "-T", "controller", "/usr/local/bin/inspect-db", "report-count", cid, target)
		count, err := strconv.Atoi(countRaw)
		if err != nil || count < 1 {
			panic(fmt.Errorf("expected integrity_reports >= 1, got %q (%v)", countRaw, err))
		}
		if download(httpClient, objURL, original) != digest {
			panic("download digest mismatch after cold repair")
		}
		assertCopies(checkedJSON(httpClient, http.MethodGet, metaURL, nil, "", http.StatusOK),
			snapshot(objectID, allWorkers...))
		fmt.Println("6. Integrity: real byte corruption reported and repaired before the next read")

		mustCompose("restart", "controller")
		until("controller restart, worker rejoin, and excess retirement", 90*time.Second, func() (bool, error) {
			return replicasSettled(httpClient, baseURL, idSet, allWorkers, nil)
		})
		if download(httpClient, objURL, original) != digest {
			panic("download digest mismatch after controller restart")
		}
		metaAfterRestart := checkedJSON(httpClient, http.MethodGet, metaURL, nil, "", http.StatusOK)
		assertCopies(metaAfterRestart, snapshot(objectID, allWorkers...))
		if !jsonEqual(metaAfterRestart["custom_metadata"], updated["custom_metadata"]) {
			panic("custom_metadata lost across controller restart")
		}

		negativePayload := []byte("two copies unavailable")
		negative := upload(httpClient, baseURL, negativePayload)
		negativeID := negative["object_id"].(string)
		created = append(created, negativeID)
		negativeChunk := negative["chunks"].([]any)[0].(map[string]any)
		negativeCID := negativeChunk["chunk_id"].(string)
		var unavailable []string
		unavailSet := map[string]bool{}
		for _, loc := range negativeChunk["locations"].([]any) {
			w := loc.(string)
			unavailable = append(unavailable, w)
			unavailSet[w] = true
		}

		statusNow := checkedJSON(httpClient, http.MethodGet, baseURL+statusPath, nil, "", http.StatusOK)
		previousBoots := map[string]string{}
		for _, item := range statusNow["workers"].([]any) {
			w := item.(map[string]any)
			wid := w["worker_id"].(string)
			if unavailSet[wid] {
				previousBoots[wid] = w["boot_id"].(string)
			}
		}

		// Freeze repair while both holders stop so the outage has no replacement.
		stopped["controller"] = true
		mustCompose("stop", "controller")
		for _, w := range unavailable {
			stopped[w] = true
		}
		mustCompose(append([]string{"stop"}, unavailable...)...)
		mustCompose("start", "controller")
		delete(stopped, "controller")

		var survivors []string
		for _, w := range allWorkers {
			if !unavailSet[w] {
				survivors = append(survivors, w)
			}
		}
		until("surviving workers ready with both copies offline", 90*time.Second, func() (bool, error) {
			return replicasSettled(httpClient, baseURL, nil, survivors, nil)
		})
		negativeURL := baseURL + objectsPath + "/" + negativeID
		failed := checkedJSON(httpClient, http.MethodGet, negativeURL, nil, "", http.StatusServiceUnavailable)
		if failed["error"].(map[string]any)["code"] != "no_valid_copy" {
			panic(fmt.Errorf("expected no_valid_copy, got %#v", failed))
		}
		mustCompose(append([]string{"start"}, unavailable...)...)
		for _, w := range unavailable {
			delete(stopped, w)
		}
		until("both new worker boots reconciled and the unavailable object repaired", 90*time.Second, func() (bool, error) {
			return replicasSettled(httpClient, baseURL, map[string]bool{negativeCID: true}, allWorkers, previousBoots)
		})
		download(httpClient, negativeURL, negativePayload)
		assertCopies(checkedJSON(httpClient, http.MethodGet, negativeURL+"/metadata", nil, "", http.StatusOK),
			snapshot(negativeID, allWorkers...))
		fmt.Println("Extra checks: restart preserved data; both copies offline produced 503")
	}()
	if runErr != nil {
		return runErr
	}

	after := checkedJSON(httpClient, http.MethodGet, baseURL+objectsPath, nil, "", http.StatusOK)
	if !jsonEqual(after, before) {
		return fmt.Errorf("objects list not restored: before=%v after=%v", before, after)
	}
	summary := map[string]any{
		"demos_passed":                  6,
		"sha256":                        digest,
		"size_bytes":                    len(original),
		"preexisting_objects_preserved": len(before["objects"].([]any)),
	}
	out, _ := json.Marshal(summary)
	fmt.Println(string(out))
	return nil
}

func main() {
	fs := flag.NewFlagSet("walkthrough", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.Usage = func() {
		fmt.Fprintln(os.Stdout, "usage: walkthrough [-h] [--disposable]")
		fmt.Fprintln(os.Stdout, "\nRun the six course demonstrations against a disposable local Compose project.")
		fmt.Fprintln(os.Stdout, "\noptions:")
		fmt.Fprintln(os.Stdout, "  -h, --help    show this help message and exit")
		fmt.Fprintln(os.Stdout, "  --disposable  confirm this Compose project may be stopped and its demo bytes corrupted")
	}
	disposable := fs.Bool("disposable", false, "confirm this Compose project may be stopped and its demo bytes corrupted")
	if err := fs.Parse(os.Args[1:]); err != nil {
		if err == flag.ErrHelp {
			os.Exit(0)
		}
		os.Exit(2)
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "walkthrough: unexpected positional arguments")
		os.Exit(2)
	}
	if !*disposable {
		fmt.Fprintln(os.Stderr, "error: Run only on a disposable local Compose deployment with --disposable")
		os.Exit(2)
	}

	port, err := compose("port", "controller", "8000")
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	httpClient := &http.Client{
		Timeout:       30 * time.Second,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: common.NoRedirect,
	}
	if err := run(httpClient, "http://"+port); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
