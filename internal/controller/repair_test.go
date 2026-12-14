package controller_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

func beatWorker(t *testing.T, env *testEnv, id common.WorkerRegistration) {
	t.Helper()
	hb := makeHeartbeat(id)
	hb.FreeBytes = 100_000_000
	resp, body := httpJSON(t, env.ts, "POST", "/internal/workers/heartbeat", hb)
	if resp.StatusCode != 200 {
		t.Fatalf("beat %s status=%d body=%s", id.WorkerID, resp.StatusCode, body)
	}
}

func loseWorker2(t *testing.T, env *testEnv) {
	t.Helper()
	env.workers.mu.Lock()
	env.workers.offline["worker2"] = true
	ids := make([]common.WorkerRegistration, 0, 3)
	for _, w := range common.WorkerIDs {
		if w != "worker2" {
			ids = append(ids, env.workers.identities[w])
		}
	}
	env.workers.mu.Unlock()

	env.advance(6)
	for _, id := range ids {
		beatWorker(t, env, id)
	}
	if err := env.app.Transfers().MaintenanceOnce(context.Background()); err != nil {
		t.Fatalf("MaintenanceOnce: %v", err)
	}
}

func runRepairOnce(t *testing.T, env *testEnv) {
	t.Helper()
	if err := env.app.Transfers().AcquireLock(context.Background()); err != nil {
		t.Fatalf("AcquireLock: %v", err)
	}
	defer env.app.Transfers().ReleaseLock()
	if err := env.app.Transfers().Repairs().RunOnce(context.Background()); err != nil {
		t.Fatalf("Repairs.RunOnce: %v", err)
	}
}

func TestWorkerOutageRepairsThenRejoinRetiresExtra(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("course"), nil)
	var obj common.ObjectMetadata
	_ = json.Unmarshal(body, &obj)
	path := "/api/v1/objects/" + obj.ObjectID.String()
	cid := obj.Chunks[0].ChunkID.String()

	loseWorker2(t, env)

	_, statusBody := httpJSON(t, env.ts, "GET", "/api/v1/admin/status", nil)
	status := decodeMap(t, statusBody)
	deficits := status["replication_deficits"].([]any)
	if len(deficits) != 1 || deficits[0].(map[string]any)["chunk_id"] != cid ||
		deficits[0].(map[string]any)["available_copy_count"].(json.Number).String() != "1" {
		t.Fatalf("deficits=%v", deficits)
	}
	if r, got := httpJSON(t, env.ts, "GET", path, nil); r.StatusCode != 200 || string(got) != "course" {
		t.Fatalf("get status=%d got=%q", r.StatusCode, got)
	}

	runRepairOnce(t, env)
	workers.mu.Lock()
	if string(workers.chunks["worker3"][cid].data) != "course" {
		workers.mu.Unlock()
		t.Fatalf("worker3 did not receive repaired chunk")
	}
	workers.mu.Unlock()

	_, statusBody = httpJSON(t, env.ts, "GET", "/api/v1/admin/status", nil)
	if len(decodeMap(t, statusBody)["replication_deficits"].([]any)) != 0 {
		t.Fatalf("expected no deficits")
	}
	_, metaBody := httpJSON(t, env.ts, "GET", path+"/metadata", nil)
	var m common.ObjectMetadata
	_ = json.Unmarshal(metaBody, &m)
	if !reflect.DeepEqual(m.Chunks[0].Locations, []string{"worker1", "worker2", "worker3"}) {
		t.Fatalf("locations=%v", m.Chunks[0].Locations)
	}

	workers.mu.Lock()
	workers.offline = map[string]bool{}
	id2 := workers.identities["worker2"]
	id2.BootID = uuid.New()
	workers.identities["worker2"] = id2
	workers.mu.Unlock()

	if r, _ := httpJSON(t, env.ts, "POST", "/internal/workers/register", id2); r.StatusCode != 200 {
		t.Fatalf("register worker2 status=%d", r.StatusCode)
	}
	beatWorker(t, env, id2)
	_ = env.app.Transfers().MaintenanceOnce(context.Background())
	runRepairOnce(t, env)

	_, statusBody = httpJSON(t, env.ts, "GET", "/api/v1/admin/status", nil)
	if len(decodeMap(t, statusBody)["repairs"].([]any)) != 0 {
		t.Fatalf("expected empty repairs after trim: %s", statusBody)
	}
	_, metaBody = httpJSON(t, env.ts, "GET", path+"/metadata", nil)
	_ = json.Unmarshal(metaBody, &m)
	remaining := m.Chunks[0].Locations
	hasW3 := false
	for _, w := range remaining {
		if w == "worker3" {
			hasW3 = true
		}
	}
	if len(remaining) != 2 || !hasW3 {
		t.Fatalf("remaining=%v, want 2 including worker3", remaining)
	}
	actual := map[string]bool{}
	workers.mu.Lock()
	for _, w := range common.WorkerIDs {
		if _, ok := workers.chunks[w][cid]; ok {
			actual[w] = true
		}
	}
	workers.mu.Unlock()
	expected := map[string]bool{}
	for _, w := range remaining {
		expected[w] = true
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("actual=%v != metadata=%v", actual, expected)
	}
}

func TestNoValidCopyNeverWritesARepair(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var obj common.ObjectMetadata
	_ = json.Unmarshal(body, &obj)
	cid := obj.Chunks[0].ChunkID.String()

	workers.mu.Lock()
	workers.getModes[controller.PlacementKey{ChunkID: cid, WorkerID: "worker1"}] = "corrupt"
	workers.getModes[controller.PlacementKey{ChunkID: cid, WorkerID: "worker2"}] = "missing"
	workers.mu.Unlock()

	resp, errBody := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+obj.ObjectID.String(), nil)
	if resp.StatusCode != 503 || decodeMap(t, errBody)["error"].(map[string]any)["code"] != "no_valid_copy" {
		t.Fatalf("status=%d body=%s", resp.StatusCode, errBody)
	}

	runRepairOnce(t, env)
	_, statusBody := httpJSON(t, env.ts, "GET", "/api/v1/admin/status", nil)
	status := decodeMap(t, statusBody)
	deficits := status["replication_deficits"].([]any)
	repairs := status["repairs"].([]any)
	if len(deficits) != 1 || deficits[0].(map[string]any)["chunk_id"] != cid ||
		deficits[0].(map[string]any)["available_copy_count"].(json.Number).String() != "0" {
		t.Fatalf("deficits=%v", deficits)
	}
	if repairs[0].(map[string]any)["error_reason"] != "no_valid_copy" {
		t.Fatalf("repairs=%v", repairs)
	}
	workers.mu.Lock()
	puts := len(workers.puts)
	workers.mu.Unlock()
	if puts != 2 {
		t.Fatalf("puts=%d, want 2", puts)
	}
}

func TestLostRepairReplyIsReauthorizedAfterControllerRestart(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env1 := startTestEnv(t, workers, nil)
	dbPath := env1.app.Config().DatabasePath
	registerAll(t, env1, false, 100_000_000)

	_, body := putObject(t, env1.ts, []byte("hello"), nil)
	var obj common.ObjectMetadata
	_ = json.Unmarshal(body, &obj)
	oid := obj.ObjectID
	cid := obj.Chunks[0].ChunkID.String()

	loseWorker2(t, env1)
	workers.mu.Lock()
	workers.lostPutReplies = int(env1.app.Config().HTTPAttempts)
	workers.mu.Unlock()

	runRepairOnce(t, env1)
	workers.mu.Lock()
	before := cloneMapForTest(workers.chunks["worker3"][cid].fields)
	workers.mu.Unlock()
	m, _ := env1.app.Store().GetManifest(oid, false)
	if !reflect.DeepEqual(m.Chunks[0].Locations, []string{"worker1", "worker2"}) {
		t.Fatalf("locations=%v", m.Chunks[0].Locations)
	}
	env1.ts.Close()
	_ = env1.app.Close()

	env2 := startTestEnvAt(t, dbPath, workers, nil)
	registerAll(t, env2, false, 100_000_000)

	workers.mu.Lock()
	after := cloneMapForTest(workers.chunks["worker3"][cid].fields)
	workers.mu.Unlock()
	if after["controller_epoch"].(int64) <= before["controller_epoch"].(int64) ||
		after["operation_sequence"].(int64) <= before["operation_sequence"].(int64) {
		t.Fatalf("after=%v <= before=%v", after, before)
	}
	m2, _ := env2.app.Store().GetManifest(oid, false)
	hasW3 := false
	for _, w := range m2.Chunks[0].Locations {
		if w == "worker3" {
			hasW3 = true
		}
	}
	if !hasW3 {
		t.Fatalf("worker3 missing from locations: %v", m2.Chunks[0].Locations)
	}
	if r, got := httpJSON(t, env2.ts, "GET", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 200 || string(got) != "hello" {
		t.Fatalf("download status=%d got=%q", r.StatusCode, got)
	}
}

func TestDeletionWhileRepairIsInFlightPreventsPublication(t *testing.T) {
	workers := newWorkerDouble(makeIdentities())
	env := startTestEnv(t, workers, nil)
	registerAll(t, env, false, 100_000_000)

	_, body := putObject(t, env.ts, []byte("hello"), nil)
	var obj common.ObjectMetadata
	_ = json.Unmarshal(body, &obj)
	oid := obj.ObjectID
	cid := obj.Chunks[0].ChunkID.String()

	loseWorker2(t, env)
	workers.mu.Lock()
	workers.observePut = func(map[string]any) {
		_, _ = env.app.Store().BeginDeletion(oid, common.WorkerIDs[:], true)
	}
	workers.mu.Unlock()

	runRepairOnce(t, env)
	m, _ := env.app.Store().GetManifest(oid, true)
	for _, w := range m.Chunks[0].Locations {
		if w == "worker3" {
			t.Fatalf("worker3 should not be in locations: %v", m.Chunks[0].Locations)
		}
	}
	if r, _ := httpJSON(t, env.ts, "GET", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 404 {
		t.Fatalf("get status=%d, want 404", r.StatusCode)
	}
	if r, _ := httpJSON(t, env.ts, "DELETE", "/api/v1/objects/"+oid.String(), nil); r.StatusCode != 503 {
		t.Fatalf("delete status=%d, want 503", r.StatusCode)
	}

	workers.mu.Lock()
	workers.offline = map[string]bool{}
	id2 := workers.identities["worker2"]
	workers.mu.Unlock()
	beatWorker(t, env, id2)
	_ = env.app.Transfers().MaintenanceOnce(context.Background())

	if st, _ := env.app.Store().ObjectState(oid); st != "DELETED" {
		t.Fatalf("state=%q, want DELETED", st)
	}
	workers.mu.Lock()
	for _, w := range common.WorkerIDs {
		if _, ok := workers.chunks[w][cid]; ok {
			workers.mu.Unlock()
			t.Fatalf("chunk %s still present on %s", cid, w)
		}
	}
	workers.mu.Unlock()
}
