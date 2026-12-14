package common

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

func identity(i int) WorkerIdentity {
	return WorkerIdentity{WorkerID: "worker" + string(rune('0'+i)), StorageID: uuid.New(), BootID: uuid.New()}
}

func TestCourseDefaultsAndEnvironment(t *testing.T) {
	s := DefaultStorageConfig()
	if s.ChunkSizeBytes != 1_000_000 || s.ReplicationFactor != 2 {
		t.Fatalf("defaults: %+v", s)
	}
	dir := t.TempDir()
	t.Setenv("OBJECT_STORE_DATABASE_PATH", dir+"/metadata.sqlite3")
	t.Setenv("OBJECT_STORE_HTTP_MAX_CONNECTIONS", "7")
	c, err := ControllerConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if c.DatabasePath != dir+"/metadata.sqlite3" || c.HTTPMaxConnections != 7 ||
		c.WorkerAddresses["worker4"] != "http://worker4:8000" {
		t.Fatalf("env config: %+v", c)
	}
}

func TestInvalidConfigurationFailsEarly(t *testing.T) {
	addrs := func(f func(i int) string) map[string]string {
		m := map[string]string{}
		for i := 1; i <= 4; i++ {
			m[WorkerIDs[i-1]] = f(i)
		}
		return m
	}
	cases := map[string]func(c *ControllerConfig){
		"replication": func(c *ControllerConfig) { c.ReplicationFactor = 3 },
		"chunk size":  func(c *ControllerConfig) { c.ChunkSizeBytes = 0 },
		"suspect":     func(c *ControllerConfig) { c.SuspectAfterSeconds = 6 },
		"nan":         func(c *ControllerConfig) { c.HeartbeatIntervalSeconds = math.NaN() },
		"inf":         func(c *ControllerConfig) { c.HTTPTimeoutSeconds = math.Inf(1) },
		"attempts":    func(c *ControllerConfig) { c.HTTPAttempts = 4 },
		"one address": func(c *ControllerConfig) { c.WorkerAddresses = map[string]string{"worker1": "http://worker1"} },
		"same":        func(c *ControllerConfig) { c.WorkerAddresses = addrs(func(int) string { return "http://same:8000" }) },
		"credentials": func(c *ControllerConfig) {
			c.WorkerAddresses = addrs(func(i int) string { return "http://user:secret@worker" + string(rune('0'+i)) })
		},
		"path": func(c *ControllerConfig) {
			c.WorkerAddresses = addrs(func(i int) string { return "http://worker" + string(rune('0'+i)) + "/fetch" })
		},
		"file scheme": func(c *ControllerConfig) {
			c.WorkerAddresses = addrs(func(i int) string { return "file://worker" + string(rune('0'+i)) })
		},
		"zero port": func(c *ControllerConfig) {
			c.WorkerAddresses = addrs(func(i int) string { return "http://worker" + string(rune('0'+i)) + ":0" })
		},
	}
	for name, change := range cases {
		c := DefaultControllerConfig()
		change(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: expected validation failure", name)
		}
	}
}

func TestEquivalentOriginsCannotAliasWorkers(t *testing.T) {
	c := DefaultControllerConfig()
	c.WorkerAddresses["worker1"] = "http://same"
	c.WorkerAddresses["worker2"] = "http://SAME:80/"
	if err := c.Validate(); err == nil {
		t.Fatal("expected alias rejection")
	}
}

func TestIdentityRejectsFetchURLAndInvalidIDs(t *testing.T) {
	id := identity(1)
	body, _ := json.Marshal(id)
	var ok WorkerRegistration
	if err := json.Unmarshal(body, &ok); err != nil {
		t.Fatal(err)
	}
	for _, change := range []map[string]any{{"worker_id": "worker5"}, {"boot_id": "../../data"}, {"address": "http://untrusted"}} {
		var m map[string]any
		_ = json.Unmarshal(body, &m)
		for k, v := range change {
			m[k] = v
		}
		raw, _ := json.Marshal(m)
		var reg WorkerRegistration
		if err := json.Unmarshal(raw, &reg); err == nil {
			t.Errorf("accepted %v", change)
		}
	}
}

func heartbeatJSON(extra map[string]any) []byte {
	id := identity(1)
	m := map[string]any{"worker_id": id.WorkerID, "storage_id": id.StorageID, "boot_id": id.BootID,
		"free_bytes": 0, "integrity_reports_more": false, "integrity_reports": []any{}}
	for k, v := range extra {
		m[k] = v
	}
	raw, _ := json.Marshal(m)
	return raw
}

func report(observed string) map[string]any {
	return map[string]any{"report_id": uuid.New(), "object_id": uuid.New(), "generation": uuid.New(),
		"chunk_id": uuid.New(), "observed_at": observed, "outcome": "corrupt"}
}

func TestHeartbeatBoundAndUTC(t *testing.T) {
	var hb WorkerHeartbeat
	raw := heartbeatJSON(map[string]any{"integrity_reports": []any{report("2026-11-08T10:00:00+05:30")}})
	if err := json.Unmarshal(raw, &hb); err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 11, 8, 4, 30, 0, 0, time.UTC)
	if !hb.IntegrityReports[0].ObservedAt.Equal(want) {
		t.Fatalf("observed_at = %v", hb.IntegrityReports[0].ObservedAt)
	}
	out, _ := json.Marshal(hb)
	if !json.Valid(out) || string(out) == "" || !contains(string(out), "Z\"") {
		t.Fatalf("expected Z suffix: %s", out)
	}
	many := make([]any, 101)
	for i := range many {
		many[i] = report("2026-11-08T10:00:00Z")
	}
	for name, raw := range map[string][]byte{
		"101 reports": heartbeatJSON(map[string]any{"integrity_reports": many}),
		"naive time":  heartbeatJSON(map[string]any{"integrity_reports": []any{report("2026-11-08T10:00:00")}}),
		"huge free":   heartbeatJSON(map[string]any{"free_bytes": uint64(1) << 63}),
	} {
		var bad WorkerHeartbeat
		if err := json.Unmarshal(raw, &bad); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestMutationHeadersMatchContract(t *testing.T) {
	h := ChunkPutHeaders{
		MutationHeaders: MutationHeaders{ObjectID: uuid.New(), Generation: uuid.New(), OperationID: uuid.New(),
			ControllerEpoch: 1, OperationSeq: 2},
		SHA256: "a" + string(make([]byte, 0)) + repeat("a", 63), LengthBytes: 123,
	}.ToHeaders()
	for _, key := range []string{"X-Object-ID", "X-Object-Generation", "X-Operation-ID", "X-Controller-Epoch",
		"X-Operation-Sequence", "X-Chunk-SHA256", "X-Chunk-Length"} {
		if _, ok := h[key]; !ok {
			t.Errorf("missing %s", key)
		}
	}
	if len(h) != 7 || h["X-Operation-Sequence"] != "2" {
		t.Fatalf("headers: %v", h)
	}
	read := ChunkReadHeaders{Generation: uuid.New(), SHA256: repeat("b", 64), LengthBytes: 0}
	if read.ToHeaders()["X-Chunk-Length"] != "0" || read.Validate() != nil {
		t.Fatal("read headers")
	}
	bad := ChunkReadHeaders{Generation: uuid.New(), SHA256: repeat("B", 64)}
	if bad.Validate() == nil {
		t.Fatal("uppercase digest accepted")
	}
}

func repeat(s string, n int) string {
	out := ""
	for i := 0; i < n; i++ {
		out += s
	}
	return out
}

func manifest(data []byte, chunkSize int) ObjectMetadata {
	now := Now()
	var chunks []ChunkMetadata
	for i := 0; i*chunkSize < len(data); i++ {
		end := (i + 1) * chunkSize
		if end > len(data) {
			end = len(data)
		}
		piece := data[i*chunkSize : end]
		chunks = append(chunks, ChunkMetadata{ChunkID: uuid.New(), Ordinal: int64(i), SizeBytes: int64(len(piece)),
			SHA256: HexSHA256(piece), Locations: []string{}})
	}
	return ObjectMetadata{ObjectID: uuid.New(), Name: "example.bin", SizeBytes: int64(len(data)),
		ContentType: "application/octet-stream", Generation: uuid.New(), CreatedAt: now, ModifiedAt: now,
		Checksum: Checksum{Algorithm: "sha256", Value: HexSHA256(data)}, ChunkSizeBytes: int64(chunkSize),
		ChunkCount: int64(len(chunks)), MetadataRevision: 1,
		CustomMetadata: map[string]any{"course": map[string]any{"part": json.Number("1")}}, Chunks: chunks}
}

func TestManifestBoundaryShapes(t *testing.T) {
	for _, size := range []int{0, 1, 3, 4, 5, 8, 9} {
		m := manifest(make([]byte, size), 4)
		if err := m.Validate(); err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var back ObjectMetadata
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		again, _ := json.Marshal(back)
		if string(raw) != string(again) {
			t.Fatalf("round trip differs:\n%s\n%s", raw, again)
		}
	}
}

func TestManifestRejectsBadShapes(t *testing.T) {
	good := manifest([]byte("abcdef"), 4)
	mutations := map[string]func(m *ObjectMetadata){
		"chunk count":  func(m *ObjectMetadata) { m.ChunkCount = 3 },
		"size":         func(m *ObjectMetadata) { m.SizeBytes = 7 },
		"order":        func(m *ObjectMetadata) { m.Chunks[0], m.Chunks[1] = m.Chunks[1], m.Chunks[0] },
		"duplicates":   func(m *ObjectMetadata) { m.Chunks[0].Locations = []string{"worker1", "worker1"} },
		"short chunks": func(m *ObjectMetadata) { m.Chunks[0].SizeBytes = 3; m.Chunks[1].SizeBytes = 3 },
	}
	for name, mutate := range mutations {
		m := manifest([]byte("abcdef"), 4)
		_ = good
		mutate(&m)
		if err := m.Validate(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	empty := manifest(nil, 4)
	empty.Checksum.Value = repeat("0", 64)
	if err := empty.Validate(); err == nil {
		t.Error("empty object with wrong digest accepted")
	}
}

func TestParseCustomMetadata(t *testing.T) {
	for _, bad := range []string{"[]", "null", "5", "broken", `{"x": NaN}`, `{"x": 1e999}`, "", `"text"`, "false",
		`{"a":1} trailing`, `{"x":` + repeat("[", 1100) + "0" + repeat("]", 1100) + "}"} {
		if _, err := ParseCustomMetadata([]byte(bad)); err == nil {
			t.Errorf("accepted %.40q", bad)
		}
	}
	m, err := ParseCustomMetadata([]byte(`{"nested":{"value":[true,null,3]},"f":1.25}`))
	if err != nil || len(m) != 2 {
		t.Fatalf("valid metadata rejected: %v", err)
	}
	out, _ := json.Marshal(m)
	if string(out) != `{"f":1.25,"nested":{"value":[true,null,3]}}` {
		t.Fatalf("round trip: %s", out)
	}
}

func TestLogsCLIOffline(t *testing.T) {
	if _, err := os.Stat("/nonexistent/db"); err == nil {
		t.Skip()
	}
	var stdout, stderr nullWriter
	if code := RunLogsCLI([]string{"--db", "/nonexistent/db"}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit = %d", code)
	}
	if code := RunLogsCLI([]string{"--format", "yaml"}, &stdout, &stderr); code != 2 {
		t.Fatalf("exit = %d", code)
	}
}

type nullWriter struct{}

func (nullWriter) Write(p []byte) (int, error) { return len(p), nil }
