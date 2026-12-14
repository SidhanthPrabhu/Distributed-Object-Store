package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"course-distributed-object-store/internal/client"
	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
	"course-distributed-object-store/internal/worker"
)

type liveCluster struct {
	t          *testing.T
	root       string
	ctrlCfg    common.ControllerConfig
	ctrlApp    *controller.App
	ctrlTS     *httptest.Server
	workerCfgs map[string]worker.WorkerConfig
	workerApps map[string]*worker.App
	workerTS   map[string]*httptest.Server
}

func startLiveCluster(t *testing.T) *liveCluster {
	t.Helper()
	root := t.TempDir()
	// Pre-bind 4 worker HTTP listeners so the controller gets distinct normalized addresses.
	workerServers := make(map[string]*httptest.Server, 4)
	workerAddrs := make(map[string]string, 4)
	for _, wid := range common.WorkerIDs {
		ts := httptest.NewServer(http.NotFoundHandler())
		workerServers[wid] = ts
		workerAddrs[wid] = ts.URL
	}

	ctrlCfg := common.DefaultControllerConfig()
	ctrlCfg.ChunkSizeBytes = 100_000 // fast multi-chunk splits (250 KB -> 3 chunks)
	ctrlCfg.DatabasePath = filepath.Join(root, "controller", "metadata.sqlite3")
	ctrlCfg.WorkerAddresses = workerAddrs
	ctrlCfg.HeartbeatIntervalSeconds = 0.05
	ctrlCfg.SuspectAfterSeconds = 0.25
	ctrlCfg.UnavailableAfterSeconds = 0.45
	ctrlCfg.ReconciliationIntervalSeconds = 0.05
	if err := ctrlCfg.Validate(); err != nil {
		t.Fatalf("ctrlCfg.Validate: %v", err)
	}

	ctrlApp := controller.NewApp(ctrlCfg)
	if err := ctrlApp.Start(context.Background()); err != nil {
		t.Fatalf("ctrlApp.Start: %v", err)
	}
	ctrlTS := httptest.NewServer(ctrlApp.Handler())

	c := &liveCluster{
		t:          t,
		root:       root,
		ctrlCfg:    ctrlCfg,
		ctrlApp:    ctrlApp,
		ctrlTS:     ctrlTS,
		workerCfgs: make(map[string]worker.WorkerConfig, 4),
		workerApps: make(map[string]*worker.App, 4),
		workerTS:   workerServers,
	}

	for _, wid := range common.WorkerIDs {
		c.startWorker(wid)
	}

	t.Cleanup(func() {
		for _, wid := range common.WorkerIDs {
			c.stopWorker(wid)
		}
		if c.ctrlTS != nil {
			c.ctrlTS.Close()
		}
		if c.ctrlApp != nil {
			_ = c.ctrlApp.Close()
		}
	})
	return c
}

func (c *liveCluster) startWorker(wid string) {
	c.t.Helper()
	wcfg := worker.DefaultWorkerConfig(wid, filepath.Join(c.root, wid))
	wcfg.ChunkSizeBytes = c.ctrlCfg.ChunkSizeBytes
	wcfg.ControllerURL = c.ctrlTS.URL
	wcfg.ScanIntervalSeconds = 0.05

	wapp, err := worker.NewApp(wcfg,
		worker.WithInitialRetryDelay(20*time.Millisecond),
		worker.WithMaxRetryDelay(100*time.Millisecond),
		worker.WithRequestTimeout(time.Second),
	)
	if err != nil {
		c.t.Fatalf("worker.NewApp(%s): %v", wid, err)
	}
	c.workerCfgs[wid] = wcfg
	c.workerApps[wid] = wapp
	c.workerTS[wid].Config.Handler = wapp.Handler()
	wapp.Start(context.Background())
}

func (c *liveCluster) stopWorker(wid string) {
	if ts := c.workerTS[wid]; ts != nil {
		ts.Config.Handler = http.NotFoundHandler()
	}
	if wapp := c.workerApps[wid]; wapp != nil {
		_ = wapp.Close()
		delete(c.workerApps, wid)
	}
}

func (c *liveCluster) restartController() {
	c.t.Helper()
	if c.ctrlTS != nil {
		c.ctrlTS.Close()
	}
	if c.ctrlApp != nil {
		_ = c.ctrlApp.Close()
	}
	// Re-create controller on a fresh listener and update workers to point to it?
	// No: workers keep using the same controller URL if we bind to the same listener!
	// Wait: httptest.Server closes its listener on Close(). Instead we can update worker apps
	// or simply re-use a fixed net.Listener or restart workers after controller restart.
	// Even simpler: restart workers pointing to the new controller URL (just like Docker Compose DNS or new port).
	c.ctrlApp = controller.NewApp(c.ctrlCfg)
	if err := c.ctrlApp.Start(context.Background()); err != nil {
		c.t.Fatalf("restart ctrlApp.Start: %v", err)
	}
	c.ctrlTS = httptest.NewServer(c.ctrlApp.Handler())
	for _, wid := range common.WorkerIDs {
		if _, running := c.workerApps[wid]; running {
			c.stopWorker(wid)
			c.startWorker(wid)
		}
	}
}

func (c *liveCluster) cli(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	full := append([]string{"--url", c.ctrlTS.URL, "--timeout", "10"}, args...)
	code := client.Run(full, nil, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func (c *liveCluster) mustCLI(args ...string) map[string]any {
	c.t.Helper()
	code, out, errOut := c.cli(args...)
	if code != 0 {
		c.t.Fatalf("cli %v failed (code=%d): stderr=%s stdout=%s", args, code, errOut, out)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		c.t.Fatalf("cli %v invalid JSON: %v\n%s", args, err, out)
	}
	return m
}

func waitUntil(t *testing.T, label string, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

func (c *liveCluster) settled(chunkIDs map[string]bool, workers []string) bool {
	code, out, _ := c.cli("status")
	if code != 0 {
		return false
	}
	var st map[string]any
	if err := json.Unmarshal([]byte(out), &st); err != nil {
		return false
	}
	states := map[string]string{}
	for _, w := range st["workers"].([]any) {
		wm := w.(map[string]any)
		states[wm["worker_id"].(string)] = wm["state"].(string)
	}
	for _, wid := range workers {
		if states[wid] != "HEALTHY" {
			return false
		}
	}
	for _, field := range []string{"replication_deficits", "repairs"} {
		for _, item := range st[field].([]any) {
			cid := item.(map[string]any)["chunk_id"].(string)
			if chunkIDs[cid] {
				return false
			}
		}
	}
	return true
}

func TestLiveMultiNodeEndToEndLifecycle(t *testing.T) {
	c := startLiveCluster(t)

	// 1. Wait until all 4 workers are healthy and controller is ready.
	waitUntil(t, "four healthy workers", 10*time.Second, func() bool {
		code, _, _ := c.cli("health")
		return code == 0 && c.settled(nil, common.WorkerIDs[:])
	})

	// 2. Upload 250 KB object (3 chunks: 100KB, 100KB, 50KB) with custom metadata.
	rng := rand.New(rand.NewSource(838))
	payload := make([]byte, 250_000)
	_, _ = rng.Read(payload)
	expectedDigest := common.HexSHA256(payload)
	srcPath := filepath.Join(c.root, "sample.bin")
	if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	uploaded := c.mustCLI("upload", srcPath, "--metadata", `{"course":"CS838","reviewed":false}`)
	oid := uploaded["object_id"].(string)
	if uploaded["checksum"].(map[string]any)["value"] != expectedDigest {
		t.Fatalf("checksum mismatch: %v", uploaded["checksum"])
	}
	chunks := uploaded["chunks"].([]any)
	if len(chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(chunks))
	}
	chunkSet := map[string]bool{}
	for _, ch := range chunks {
		cm := ch.(map[string]any)
		cid := cm["chunk_id"].(string)
		chunkSet[cid] = true
		locs := cm["locations"].([]any)
		if len(locs) != 2 {
			t.Fatalf("chunk %s locations=%v", cid, locs)
		}
		for _, l := range locs {
			chunkFile := filepath.Join(c.root, l.(string), "chunks", cid+".bin")
			data, err := os.ReadFile(chunkFile)
			if err != nil {
				t.Fatalf("missing chunk file %s: %v", chunkFile, err)
			}
			if common.HexSHA256(data) != cm["sha256"].(string) {
				t.Fatalf("chunk %s on %s digest mismatch", cid, l)
			}
		}
	}

	// 3. List, inspect, metadata, and PATCH without modifying chunks on disk.
	listed := c.mustCLI("list")
	if len(listed["objects"].([]any)) != 1 {
		t.Fatalf("list=%v", listed)
	}
	inspected := c.mustCLI("inspect", oid)
	if len(inspected["chunks"].([]any)) != 3 {
		t.Fatalf("inspect=%v", inspected)
	}
	patched := c.mustCLI("patch", oid, `{"reviewed":true,"demo":4}`)
	if int(patched["metadata_revision"].(float64)) != 2 ||
		patched["custom_metadata"].(map[string]any)["reviewed"] != true {
		t.Fatalf("patched=%v", patched)
	}

	// 4. Download & verify SHA-256.
	dl1 := filepath.Join(c.root, "dl1.bin")
	dlRes1 := c.mustCLI("download", oid, dl1, "--sha256", expectedDigest)
	if dlRes1["sha256"] != expectedDigest || dlRes1["used_repaired_chunks"] != false {
		t.Fatalf("dl1=%v", dlRes1)
	}
	got1, _ := os.ReadFile(dl1)
	if !bytes.Equal(got1, payload) {
		t.Fatal("dl1 content mismatch")
	}

	// 5. Stop worker2 -> fallback download works, controller repairs missing replicas,
	//    restart worker2 -> rejoins and excess replicas are retired back to 2 copies.
	c.stopWorker("worker2")
	waitUntil(t, "worker2 unavailable and deficits repaired", 10*time.Second, func() bool {
		st := c.mustCLI("status")
		w2State := ""
		for _, w := range st["workers"].([]any) {
			wm := w.(map[string]any)
			if wm["worker_id"] == "worker2" {
				w2State = wm["state"].(string)
			}
		}
		return w2State == "UNAVAILABLE" && len(st["replication_deficits"].([]any)) == 0
	})

	dl2 := filepath.Join(c.root, "dl2.bin")
	c.mustCLI("download", oid, dl2, "--sha256", expectedDigest)

	c.startWorker("worker2")
	waitUntil(t, "worker2 rejoin and excess retirement settled", 10*time.Second, func() bool {
		return c.settled(chunkSet, common.WorkerIDs[:])
	})
	metaAfterRejoin := c.mustCLI("metadata", oid)
	for _, ch := range metaAfterRejoin["chunks"].([]any) {
		locs := ch.(map[string]any)["locations"].([]any)
		if len(locs) != 2 {
			t.Fatalf("expected 2 copies after retirement, got %v", locs)
		}
	}

	// 6. Real byte corruption on one chunk -> background scan detects, controller repairs,
	//    and next download proves repaired chunk was used.
	firstChunk := metaAfterRejoin["chunks"].([]any)[0].(map[string]any)
	targetCID := firstChunk["chunk_id"].(string)
	targetWorker := firstChunk["locations"].([]any)[0].(string)
	oidUUID := common.ObjectMetadata{}.ObjectID
	_ = oidUUID
	// Parse UUIDs via CorruptChunk
	var objMeta common.ObjectMetadata
	rawMeta, _ := json.Marshal(metaAfterRejoin)
	_ = json.Unmarshal(rawMeta, &objMeta)
	if _, err := worker.CorruptChunk(c.workerCfgs[targetWorker], objMeta.ObjectID, objMeta.Chunks[0].ChunkID); err != nil {
		t.Fatalf("CorruptChunk: %v", err)
	}
	waitUntil(t, "cold corruption repaired", 10*time.Second, func() bool {
		rep := c.mustCLI("repairs", "--chunk-id", targetCID, "--format", "json")
		for _, r := range rep["repairs"].([]any) {
			rm := r.(map[string]any)
			reason, _ := rm["reason"].(string)
			if rm["destination_worker_id"] == targetWorker && (reason == "corrupt" || reason == "reconciliation_read_failed") {
				return c.settled(chunkSet, common.WorkerIDs[:])
			}
		}
		return false
	})

	dl3 := filepath.Join(c.root, "dl3.bin")
	dlRes3 := c.mustCLI("download", oid, dl3, "--sha256", expectedDigest)
	if dlRes3["used_repaired_chunks"] != true {
		t.Fatalf("expected used_repaired_chunks=true, got %v", dlRes3)
	}

	// 7. Logs (--include-workers) and offline RunLogsCLI both work.
	mergedLogs := c.mustCLI("logs", "--include-workers", "--limit", "50", "--format", "json")
	if int(mergedLogs["count"].(float64)) == 0 {
		t.Fatal("expected merged logs")
	}
	var cliOut, cliErr bytes.Buffer
	if code := common.RunLogsCLI([]string{"--db", c.ctrlCfg.DatabasePath, "--repairs"}, &cliOut, &cliErr); code != 0 {
		t.Fatalf("RunLogsCLI repairs failed: %s", cliErr.String())
	}
	if !strings.Contains(cliOut.String(), "CHUNK REPAIRED") {
		t.Fatalf("expected CHUNK REPAIRED in output: %s", cliOut.String())
	}

	// 8. Controller restart preserves epoch increment and metadata.
	prevEpoch := c.ctrlApp.Store().Epoch()
	c.restartController()
	waitUntil(t, "cluster ready after controller restart", 10*time.Second, func() bool {
		code, _, _ := c.cli("health")
		return code == 0 && c.settled(chunkSet, common.WorkerIDs[:])
	})
	if c.ctrlApp.Store().Epoch() != prevEpoch+1 {
		t.Fatalf("epoch = %d, want %d", c.ctrlApp.Store().Epoch(), prevEpoch+1)
	}
	metaAfterRestart := c.mustCLI("metadata", oid)
	if metaAfterRestart["custom_metadata"].(map[string]any)["demo"] != float64(4) {
		t.Fatalf("custom_metadata lost across restart: %v", metaAfterRestart["custom_metadata"])
	}

	// 9. Both holders of a small object offline -> 503 no_valid_copy, then recover on start.
	smallPath := filepath.Join(c.root, "small.bin")
	smallBytes := []byte("two copies unavailable")
	_ = os.WriteFile(smallPath, smallBytes, 0o600)
	smallObj := c.mustCLI("upload", smallPath)
	smallID := smallObj["object_id"].(string)
	smallHolders := smallObj["chunks"].([]any)[0].(map[string]any)["locations"].([]any)
	holders := []string{smallHolders[0].(string), smallHolders[1].(string)}
	survivors := make([]string, 0, 2)
	for _, wid := range common.WorkerIDs {
		if wid != holders[0] && wid != holders[1] {
			survivors = append(survivors, wid)
		}
	}
	for _, h := range holders {
		c.stopWorker(h)
	}
	waitUntil(t, "both holders unavailable", 10*time.Second, func() bool {
		st := c.mustCLI("status")
		states := map[string]string{}
		for _, w := range st["workers"].([]any) {
			wm := w.(map[string]any)
			states[wm["worker_id"].(string)] = wm["state"].(string)
		}
		return states[holders[0]] == "UNAVAILABLE" && states[holders[1]] == "UNAVAILABLE" &&
			c.settled(nil, survivors)
	})
	dlFail := filepath.Join(c.root, "dlfail.bin")
	code, _, errMsg := c.cli("download", smallID, dlFail)
	if code == 0 || !strings.Contains(errMsg, "no_valid_copy") {
		t.Fatalf("expected 503 no_valid_copy, got code=%d err=%s", code, errMsg)
	}
	for _, h := range holders {
		c.startWorker(h)
	}
	smallCID := smallObj["chunks"].([]any)[0].(map[string]any)["chunk_id"].(string)
	waitUntil(t, "small object recovered after holders restart", 15*time.Second, func() bool {
		return c.settled(map[string]bool{smallCID: true}, common.WorkerIDs[:])
	})
	dlSmall := filepath.Join(c.root, "dlsmall.bin")
	c.mustCLI("download", smallID, dlSmall, "--sha256", common.HexSHA256(smallBytes))

	// 10. Durable delete removes all chunk files from all 4 workers.
	for _, id := range []string{oid, smallID} {
		del := c.mustCLI("delete", id)
		if del["deleted"] != true {
			t.Fatalf("delete %s=%v", id, del)
		}
	}
	listedAfter := c.mustCLI("list")
	if len(listedAfter["objects"].([]any)) != 0 {
		t.Fatalf("expected empty list, got %v", listedAfter)
	}
	for _, wid := range common.WorkerIDs {
		entries, err := os.ReadDir(filepath.Join(c.root, wid, "chunks"))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("worker %s still has chunk files: %v", wid, entries)
		}
	}
	_ = fmt.Sprintf("verified")
}
