package controller_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

func makeHeartbeat(id common.WorkerRegistration, reports ...common.IntegrityReport) common.WorkerHeartbeat {
	if reports == nil {
		reports = []common.IntegrityReport{}
	}
	return common.WorkerHeartbeat{
		WorkerID:             id.WorkerID,
		StorageID:            id.StorageID,
		BootID:               id.BootID,
		FreeBytes:            123,
		IntegrityReports:     reports,
		IntegrityReportsMore: false,
	}
}

func makeIntegrityReport() common.IntegrityReport {
	return common.IntegrityReport{
		ReportID:   uuid.New(),
		ObjectID:   uuid.New(),
		Generation: uuid.New(),
		ChunkID:    uuid.New(),
		ObservedAt: common.Now(),
		Outcome:    "corrupt",
	}
}

func TestFourWorkersRegisterButAreNotTrusted(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	registry := controller.NewWorkerRegistry(store, common.DefaultControllerConfig())

	for _, id := range identities {
		reg, err := registry.Register(id)
		if err != nil || reg.State != common.StateReconciling {
			t.Fatalf("Register(%s)=%+v err=%v", id.WorkerID, reg, err)
		}
		hb, err := registry.Heartbeat(makeHeartbeat(id))
		if err != nil || hb.State != common.StateReconciling {
			t.Fatalf("Heartbeat(%s)=%+v err=%v", id.WorkerID, hb, err)
		}
	}
	snap, err := registry.Snapshot()
	if err != nil || len(snap) != 4 {
		t.Fatalf("Snapshot len=%d err=%v, want 4", len(snap), err)
	}
	eligible, err := registry.EligibleWorkerIDs()
	if err != nil || len(eligible) != 0 {
		t.Fatalf("eligible=%v err=%v, want []", eligible, err)
	}
}

func TestPersistentStorageBindingsAndStaleBoots(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	registry := controller.NewWorkerRegistry(store, common.DefaultControllerConfig())

	original := identities[0]
	if _, err := registry.Register(original); err != nil {
		t.Fatalf("Register original: %v", err)
	}

	_, err := registry.Register(common.WorkerRegistration{
		WorkerID:  "worker2",
		StorageID: original.StorageID,
		BootID:    uuid.New(),
	})
	assertAPIError(t, err, 409, "identity_conflict")

	_, err = registry.Register(common.WorkerRegistration{
		WorkerID:  "worker1",
		StorageID: uuid.New(),
		BootID:    uuid.New(),
	})
	assertAPIError(t, err, 409, "identity_conflict")

	replacement := common.WorkerRegistration{
		WorkerID:  "worker1",
		StorageID: original.StorageID,
		BootID:    uuid.New(),
	}
	if _, err := registry.Register(replacement); err != nil {
		t.Fatalf("Register replacement: %v", err)
	}
	_, err = registry.Heartbeat(makeHeartbeat(original))
	assertAPIError(t, err, 409, "registration_required")
	_, err = registry.Register(original)
	assertAPIError(t, err, 409, "registration_required")

	hb, err := registry.Heartbeat(makeHeartbeat(replacement))
	if err != nil || hb.State != common.StateReconciling {
		t.Fatalf("Heartbeat replacement=%+v err=%v", hb, err)
	}
}

func TestLocalHeartbeatAgeTransitionsWithoutRemoteClock(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	now := 100.0
	registry := controller.NewWorkerRegistry(store, common.DefaultControllerConfig(), func() float64 { return now })

	if _, err := registry.Register(identities[0]); err != nil {
		t.Fatalf("Register: %v", err)
	}
	now += 3.1
	snap, err := registry.Snapshot()
	if err != nil || snap[0]["state"] != common.StateSuspect {
		t.Fatalf("state=%v err=%v, want SUSPECT", snap[0]["state"], err)
	}
	now += 2.1
	snap, err = registry.Snapshot()
	if err != nil || snap[0]["state"] != common.StateUnavailable {
		t.Fatalf("state=%v err=%v, want UNAVAILABLE", snap[0]["state"], err)
	}
	eligible, err := registry.EligibleWorkerIDs()
	if err != nil || len(eligible) != 0 {
		t.Fatalf("eligible=%v err=%v, want []", eligible, err)
	}
	if _, err := registry.Heartbeat(makeHeartbeat(identities[0])); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	snap, err = registry.Snapshot()
	if err != nil || snap[0]["state"] != common.StateReconciling {
		t.Fatalf("state=%v err=%v, want RECONCILING", snap[0]["state"], err)
	}
}

func TestReportsAcknowledgedAfterDurableCommitAndDeduplicated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.sqlite3")
	identities := makeIdentities()
	fault := makeIntegrityReport()
	msg := makeHeartbeat(identities[0], fault)

	store1, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 1: %v", err)
	}
	registry1 := controller.NewWorkerRegistry(store1, common.DefaultControllerConfig())
	if _, err := registry1.Register(identities[0]); err != nil {
		t.Fatalf("Register: %v", err)
	}
	for i := 0; i < 2; i++ {
		hb, err := registry1.Heartbeat(msg)
		if err != nil {
			t.Fatalf("Heartbeat %d: %v", i, err)
		}
		if !reflect.DeepEqual(hb.AcknowledgedReportIDs, []uuid.UUID{fault.ReportID}) {
			t.Fatalf("acked=%v, want [%s]", hb.AcknowledgedReportIDs, fault.ReportID)
		}
	}
	pending, err := store1.PendingReports()
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending=%d err=%v, want 1", len(pending), err)
	}
	_ = store1.Close()

	store2, err := controller.NewMetadataStore(path)
	if err != nil {
		t.Fatalf("NewMetadataStore 2: %v", err)
	}
	defer store2.Close()

	registry2 := controller.NewWorkerRegistry(store2, common.DefaultControllerConfig())
	_, err = registry2.Heartbeat(msg)
	assertAPIError(t, err, 409, "registration_required")

	if _, err := registry2.Register(identities[0]); err != nil {
		t.Fatalf("Register after restart: %v", err)
	}
	hb, err := registry2.Heartbeat(msg)
	if err != nil {
		t.Fatalf("Heartbeat after restart: %v", err)
	}
	if !reflect.DeepEqual(hb.AcknowledgedReportIDs, []uuid.UUID{fault.ReportID}) {
		t.Fatalf("acked=%v, want [%s]", hb.AcknowledgedReportIDs, fault.ReportID)
	}
	pending, err = store2.PendingReports()
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending=%d err=%v, want 1", len(pending), err)
	}
}

func TestConflictingReportBatchRollsBackWithoutAck(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	registry := controller.NewWorkerRegistry(store, common.DefaultControllerConfig())

	if _, err := registry.Register(identities[0]); err != nil {
		t.Fatalf("Register: %v", err)
	}
	fault := makeIntegrityReport()
	if _, err := registry.Heartbeat(makeHeartbeat(identities[0], fault)); err != nil {
		t.Fatalf("Heartbeat initial: %v", err)
	}

	newFault := makeIntegrityReport()
	changedFault := fault
	changedFault.Outcome = "missing"
	_, err := registry.Heartbeat(makeHeartbeat(identities[0], newFault, changedFault))
	assertAPIError(t, err, 409, "report_conflict")

	pending, err := store.PendingReports()
	if err != nil || len(pending) != 1 || pending[0]["report_id"] != fault.ReportID.String() {
		t.Fatalf("pending=%v err=%v", pending, err)
	}
}

func TestReportStorageFailureIsNotAcknowledged(t *testing.T) {
	store := newTestStore(t)
	identities := makeIdentities()
	registry := controller.NewWorkerRegistry(store, common.DefaultControllerConfig())

	if _, err := registry.Register(identities[0]); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := store.WithTx(func(conn *sql.Conn) error {
		_, err := conn.ExecContext(context.Background(), `CREATE TRIGGER fail_report BEFORE INSERT ON integrity_reports
			BEGIN SELECT RAISE(ABORT, 'injected report storage failure'); END`)
		return err
	}); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	if _, err := registry.Heartbeat(makeHeartbeat(identities[0], makeIntegrityReport())); err == nil {
		t.Fatalf("expected error from trigger")
	}
	pending, err := store.PendingReports()
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%v err=%v, want empty", pending, err)
	}
	workers, err := store.Workers()
	if err != nil || workers[0]["last_heartbeat_at"] != nil {
		t.Fatalf("workers[0].last_heartbeat_at=%v err=%v, want nil", workers[0]["last_heartbeat_at"], err)
	}
}
