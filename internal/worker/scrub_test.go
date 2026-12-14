package worker

import (
	"bytes"
	"testing"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

func TestFixedScanCursorAndFaultSurviveWorkerRestart(t *testing.T) {
	cfg := testConfig(t)
	low := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	high := uuid.MustParse("00000000-0000-0000-0000-000000000002")

	header := testPutHeaders(testData)
	secondHeader := testLaterPut(header, 2)

	first, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Put(low, header, testData); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Put(high, secondHeader, testData); err != nil {
		t.Fatal(err)
	}
	if err := first.ScanOnce(); err != nil {
		t.Fatal(err)
	}
	changed, err := CorruptChunk(cfg, header.ObjectID, high)
	if err != nil {
		t.Fatal(err)
	}
	if changed["corrupted_sha256"] == header.SHA256 {
		t.Fatal("expected corrupted_sha256 to differ from original sha256")
	}
	reports, more, err := first.IntegrityBatch()
	if err != nil || len(reports) != 0 || more {
		t.Fatalf("expected empty batch before scanning high, err=%v len=%d more=%v", err, len(reports), more)
	}
	_ = first.Close()

	second, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.ScanOnce(); err != nil {
		t.Fatal(err)
	}
	reports, more, err = second.IntegrityBatch()
	if err != nil || more || len(reports) != 1 {
		t.Fatalf("expected 1 integrity report, err=%v more=%v len=%d", err, more, len(reports))
	}
	report := reports[0]
	if report.ChunkID != high || report.Outcome != "corrupt" {
		t.Fatalf("unexpected report: %+v", report)
	}
	reportsAgain, _, err := second.IntegrityBatch()
	if err != nil || len(reportsAgain) != 1 || reportsAgain[0] != report {
		t.Fatalf("expected identical unacknowledged report on retry: %+v", reportsAgain)
	}
	inv, err := second.Inventory()
	if err != nil {
		t.Fatal(err)
	}
	if inv.Chunks[0].State != "valid" || inv.Chunks[1].ExpectedSHA256 != header.SHA256 {
		t.Fatalf("unexpected inventory: %+v", inv.Chunks)
	}
	_ = second.Close()

	third, err := NewChunkStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer third.Close()

	reportsThird, _, err := third.IntegrityBatch()
	if err != nil || len(reportsThird) != 1 || reportsThird[0] != report {
		t.Fatalf("expected report to survive restart: %+v", reportsThird)
	}
	if err := third.AcknowledgeReports([]uuid.UUID{report.ReportID}); err != nil {
		t.Fatal(err)
	}
	if err := third.ScanOnce(); err != nil {
		t.Fatal(err)
	}
	if err := third.ScanOnce(); err != nil {
		t.Fatal(err)
	}
	reportsAfterAck, moreAfterAck, err := third.IntegrityBatch()
	if err != nil || len(reportsAfterAck) != 0 || moreAfterAck {
		t.Fatalf("expected empty integrity batch after ack, err=%v len=%d more=%v", err, len(reportsAfterAck), moreAfterAck)
	}
	if _, err := third.Put(high, testLaterPut(secondHeader, 3), testData); err != nil {
		t.Fatal(err)
	}
	if got, err := third.Get(high, testReadHeaders(header)); err != nil || !bytes.Equal(got, testData) {
		t.Fatalf("Get(high) failed: %v", err)
	}
	if got, err := third.Get(low, testReadHeaders(header)); err != nil || !bytes.Equal(got, testData) {
		t.Fatalf("Get(low) failed: %v", err)
	}
	if _, err := CorruptChunk(cfg, uuid.MustParse("00000000-0000-0000-0000-000000000003"), low); err == nil {
		t.Fatal("expected CorruptChunk to fail for wrong object_id")
	}

	// Verify FAULT_INJECTED log was recorded cleanly.
	logs, err := third.QueryLogs(common.LogFilter{Limit: 100, EventType: "FAULT_INJECTED"})
	if err != nil || len(logs) != 1 {
		t.Fatalf("expected 1 FAULT_INJECTED log, err=%v len=%d", err, len(logs))
	}
}
