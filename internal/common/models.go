// Package common holds the controller/worker wire types from docs/COURSE-CONTRACT.md.
package common

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// WorkerIDs are the four configured storage workers.
var WorkerIDs = [4]string{"worker1", "worker2", "worker3", "worker4"}

// IsValidWorkerID reports whether id is one of worker1..worker4.
func IsValidWorkerID(id string) bool {
	for _, w := range WorkerIDs {
		if w == id {
			return true
		}
	}
	return false
}

// WorkerState is the controller's view of a worker.
type WorkerState string

const (
	StateReconciling WorkerState = "RECONCILING"
	StateHealthy     WorkerState = "HEALTHY"
	StateSuspect     WorkerState = "SUSPECT"
	StateUnavailable WorkerState = "UNAVAILABLE"
)

// Valid reports whether the state is one of the four known states.
func (s WorkerState) Valid() bool {
	switch s {
	case StateReconciling, StateHealthy, StateSuspect, StateUnavailable:
		return true
	}
	return false
}

// MaxInt is the largest accepted signed 64-bit wire integer.
const MaxInt = math.MaxInt64

var sha256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

// EmptySHA256 is the digest of zero bytes.
var EmptySHA256 = func() string { h := sha256.Sum256(nil); return hex.EncodeToString(h[:]) }()

// ValidateSHA256 checks for 64 lowercase hex digits.
func ValidateSHA256(s string) error {
	if !sha256Re.MatchString(s) {
		return errors.New("invalid SHA-256 digest")
	}
	return nil
}

func validateWorker(id string) error {
	if !IsValidWorkerID(id) {
		return fmt.Errorf("invalid worker id %q", id)
	}
	return nil
}

func nonNeg(name string, v int64) error {
	if v < 0 {
		return fmt.Errorf("%s must be non-negative", name)
	}
	return nil
}

func positive(name string, v int64) error {
	if v <= 0 {
		return fmt.Errorf("%s must be positive", name)
	}
	return nil
}

// ---------- time ----------

// UTCTime is a timezone-aware instant that serializes as UTC RFC 3339.
type UTCTime struct{ time.Time }

// NewUTCTime normalizes t to UTC with microsecond precision (like Python datetimes).
func NewUTCTime(t time.Time) UTCTime {
	return UTCTime{time.Unix(0, t.UnixNano()).UTC().Truncate(time.Microsecond)}
}

// Now returns the current instant.
func Now() UTCTime { return NewUTCTime(time.Now()) }

const wireTimeLayout = "2006-01-02T15:04:05.000000Z"

// MarshalJSON writes fixed-width UTC so string order equals time order.
func (t UTCTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.Time.UTC().Format(wireTimeLayout))
}

// UnmarshalJSON requires a timezone-aware RFC 3339 timestamp.
func (t *UTCTime) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return errors.New("timestamp must be a string")
	}
	parsed, err := ParseUTCTime(s)
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

// ParseUTCTime parses RFC 3339 text that carries a timezone.
func ParseUTCTime(s string) (UTCTime, error) {
	if len(s) > 10 && s[10] == ' ' {
		s = s[:10] + "T" + s[11:]
	}
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return UTCTime{}, fmt.Errorf("invalid timezone-aware timestamp: %w", err)
	}
	return NewUTCTime(parsed), nil
}

// FormatSQLiteTime renders the timestamp the way Python's isoformat() did for UTC values.
func FormatSQLiteTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000") + "+00:00"
}

// SQLiteNow is the current time in the persisted text format.
func SQLiteNow() string { return FormatSQLiteTime(time.Now()) }

// ---------- strict JSON helpers ----------

// ErrValidation marks a wire-level validation failure.
var ErrValidation = errors.New("validation failed")

// strictUnmarshal decodes a JSON object, rejecting unknown and missing required keys.
func strictUnmarshal(data []byte, dst any, required ...string) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(data, &keys); err != nil || keys == nil {
		return errors.New("expected a JSON object")
	}
	for _, key := range required {
		if _, ok := keys[key]; !ok {
			return fmt.Errorf("missing field %q", key)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

// DecodeModel strictly decodes one JSON document into a validated model.
func DecodeModel(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("%w: trailing data", ErrValidation)
	}
	return nil
}

// MaxMetadataDepth bounds nesting of custom metadata.
const MaxMetadataDepth = 512

func jsonDepthOK(raw []byte) bool {
	depth := 0
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			if c == '\\' {
				i++
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '[', '{':
			depth++
			if depth > MaxMetadataDepth {
				return false
			}
		case ']', '}':
			depth--
		}
	}
	return true
}

func finiteNumbers(v any) bool {
	switch x := v.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		return err == nil && !math.IsInf(f, 0) && !math.IsNaN(f)
	case map[string]any:
		for _, item := range x {
			if !finiteNumbers(item) {
				return false
			}
		}
	case []any:
		for _, item := range x {
			if !finiteNumbers(item) {
				return false
			}
		}
	}
	return true
}

// ErrMetadata is returned for invalid custom metadata.
var ErrMetadata = errors.New("Metadata must be a JSON object")

// ParseCustomMetadata accepts only a finite JSON object of bounded depth.
func ParseCustomMetadata(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) || !jsonDepthOK(raw) {
		return nil, ErrMetadata
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, ErrMetadata
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrMetadata
	}
	obj, ok := value.(map[string]any)
	if !ok || !finiteNumbers(obj) {
		return nil, ErrMetadata
	}
	return obj, nil
}

// ---------- error envelope ----------

type ErrorDetail struct {
	Code      string    `json:"code"`
	Message   string    `json:"message"`
	RequestID uuid.UUID `json:"request_id"`
}

type ErrorEnvelope struct {
	Error ErrorDetail `json:"error"`
}

func (e *ErrorDetail) UnmarshalJSON(data []byte) error {
	type alias ErrorDetail
	var a alias
	if err := strictUnmarshal(data, &a, "code", "message", "request_id"); err != nil {
		return err
	}
	*e = ErrorDetail(a)
	return nil
}

func (e *ErrorEnvelope) UnmarshalJSON(data []byte) error {
	type alias ErrorEnvelope
	var a alias
	if err := strictUnmarshal(data, &a, "error"); err != nil {
		return err
	}
	*e = ErrorEnvelope(a)
	return nil
}

// ---------- worker identity and membership ----------

type WorkerIdentity struct {
	WorkerID  string    `json:"worker_id"`
	StorageID uuid.UUID `json:"storage_id"`
	BootID    uuid.UUID `json:"boot_id"`
}

func (w *WorkerIdentity) Validate() error { return validateWorker(w.WorkerID) }

func (w *WorkerIdentity) UnmarshalJSON(data []byte) error {
	type alias WorkerIdentity
	var a alias
	if err := strictUnmarshal(data, &a, "worker_id", "storage_id", "boot_id"); err != nil {
		return err
	}
	*w = WorkerIdentity(a)
	return w.Validate()
}

// WorkerRegistration is identical to WorkerIdentity on the wire.
type WorkerRegistration = WorkerIdentity

type RegistrationResponse struct {
	ControllerEpoch          int64       `json:"controller_epoch"`
	HeartbeatIntervalSeconds float64     `json:"heartbeat_interval_seconds"`
	State                    WorkerState `json:"state"`
}

func (r *RegistrationResponse) UnmarshalJSON(data []byte) error {
	type alias RegistrationResponse
	a := alias{State: StateReconciling}
	if err := strictUnmarshal(data, &a, "controller_epoch", "heartbeat_interval_seconds"); err != nil {
		return err
	}
	*r = RegistrationResponse(a)
	if err := positive("controller_epoch", r.ControllerEpoch); err != nil {
		return err
	}
	if !(r.HeartbeatIntervalSeconds > 0) || math.IsInf(r.HeartbeatIntervalSeconds, 0) {
		return errors.New("heartbeat_interval_seconds must be positive")
	}
	if r.State != StateReconciling {
		return errors.New("state must be RECONCILING")
	}
	return nil
}

type IntegrityReport struct {
	ReportID   uuid.UUID `json:"report_id"`
	ObjectID   uuid.UUID `json:"object_id"`
	Generation uuid.UUID `json:"generation"`
	ChunkID    uuid.UUID `json:"chunk_id"`
	ObservedAt UTCTime   `json:"observed_at"`
	Outcome    string    `json:"outcome"`
}

func (r *IntegrityReport) Validate() error {
	switch r.Outcome {
	case "corrupt", "missing", "read_error":
		return nil
	}
	return fmt.Errorf("invalid outcome %q", r.Outcome)
}

func (r *IntegrityReport) UnmarshalJSON(data []byte) error {
	type alias IntegrityReport
	var a alias
	if err := strictUnmarshal(data, &a, "report_id", "object_id", "generation", "chunk_id",
		"observed_at", "outcome"); err != nil {
		return err
	}
	*r = IntegrityReport(a)
	return r.Validate()
}

type WorkerHeartbeat struct {
	WorkerID             string            `json:"worker_id"`
	StorageID            uuid.UUID         `json:"storage_id"`
	BootID               uuid.UUID         `json:"boot_id"`
	FreeBytes            int64             `json:"free_bytes"`
	IntegrityReports     []IntegrityReport `json:"integrity_reports"`
	IntegrityReportsMore bool              `json:"integrity_reports_more"`
}

func (h WorkerHeartbeat) Identity() WorkerIdentity {
	return WorkerIdentity{WorkerID: h.WorkerID, StorageID: h.StorageID, BootID: h.BootID}
}

func (h WorkerHeartbeat) MarshalJSON() ([]byte, error) {
	type alias WorkerHeartbeat
	if h.IntegrityReports == nil {
		h.IntegrityReports = []IntegrityReport{}
	}
	return json.Marshal(alias(h))
}

func (h *WorkerHeartbeat) UnmarshalJSON(data []byte) error {
	type alias WorkerHeartbeat
	var a alias
	if err := strictUnmarshal(data, &a, "worker_id", "storage_id", "boot_id", "free_bytes",
		"integrity_reports", "integrity_reports_more"); err != nil {
		return err
	}
	*h = WorkerHeartbeat(a)
	if err := validateWorker(h.WorkerID); err != nil {
		return err
	}
	if err := nonNeg("free_bytes", h.FreeBytes); err != nil {
		return err
	}
	if h.IntegrityReports == nil {
		return errors.New("integrity_reports must be a list")
	}
	if len(h.IntegrityReports) > 100 {
		return errors.New("too many integrity reports")
	}
	return nil
}

type HeartbeatResponse struct {
	ControllerEpoch       int64       `json:"controller_epoch"`
	State                 WorkerState `json:"state"`
	AcknowledgedReportIDs []uuid.UUID `json:"acknowledged_report_ids"`
}

func (h HeartbeatResponse) MarshalJSON() ([]byte, error) {
	type alias HeartbeatResponse
	if h.AcknowledgedReportIDs == nil {
		h.AcknowledgedReportIDs = []uuid.UUID{}
	}
	return json.Marshal(alias(h))
}

func (h *HeartbeatResponse) UnmarshalJSON(data []byte) error {
	type alias HeartbeatResponse
	var a alias
	if err := strictUnmarshal(data, &a, "controller_epoch", "state", "acknowledged_report_ids"); err != nil {
		return err
	}
	*h = HeartbeatResponse(a)
	if err := positive("controller_epoch", h.ControllerEpoch); err != nil {
		return err
	}
	if !h.State.Valid() {
		return errors.New("invalid worker state")
	}
	if h.AcknowledgedReportIDs == nil {
		return errors.New("acknowledged_report_ids must be a list")
	}
	return nil
}

// ---------- inventory ----------

type InventoryChunk struct {
	ObjectID       uuid.UUID `json:"object_id"`
	Generation     uuid.UUID `json:"generation"`
	ChunkID        uuid.UUID `json:"chunk_id"`
	LengthBytes    int64     `json:"length_bytes"`
	ExpectedSHA256 string    `json:"expected_sha256"`
	State          string    `json:"state"`
	OperationSeq   int64     `json:"operation_sequence"`
	LastVerifiedAt *UTCTime  `json:"last_verified_at"`
}

func (c *InventoryChunk) UnmarshalJSON(data []byte) error {
	type alias InventoryChunk
	var a alias
	if err := strictUnmarshal(data, &a, "object_id", "generation", "chunk_id", "length_bytes",
		"expected_sha256", "state", "operation_sequence", "last_verified_at"); err != nil {
		return err
	}
	*c = InventoryChunk(a)
	if err := nonNeg("length_bytes", c.LengthBytes); err != nil {
		return err
	}
	if err := ValidateSHA256(c.ExpectedSHA256); err != nil {
		return err
	}
	if n := utf8.RuneCountInString(c.State); n < 1 || n > 64 {
		return errors.New("invalid state length")
	}
	return positive("operation_sequence", c.OperationSeq)
}

type WorkerInventory struct {
	WorkerID  string           `json:"worker_id"`
	StorageID uuid.UUID        `json:"storage_id"`
	BootID    uuid.UUID        `json:"boot_id"`
	Chunks    []InventoryChunk `json:"chunks"`
}

func (w WorkerInventory) MarshalJSON() ([]byte, error) {
	type alias WorkerInventory
	if w.Chunks == nil {
		w.Chunks = []InventoryChunk{}
	}
	return json.Marshal(alias(w))
}

func (w *WorkerInventory) UnmarshalJSON(data []byte) error {
	type alias WorkerInventory
	var a alias
	if err := strictUnmarshal(data, &a, "worker_id", "storage_id", "boot_id", "chunks"); err != nil {
		return err
	}
	*w = WorkerInventory(a)
	if err := validateWorker(w.WorkerID); err != nil {
		return err
	}
	if w.Chunks == nil {
		return errors.New("chunks must be a list")
	}
	seen := map[uuid.UUID]bool{}
	for _, c := range w.Chunks {
		if seen[c.ChunkID] {
			return errors.New("Inventory contains duplicate chunk IDs")
		}
		seen[c.ChunkID] = true
	}
	return nil
}

// ---------- mutation headers ----------

// MutationHeaders identify an authorized controller mutation.
type MutationHeaders struct {
	ObjectID        uuid.UUID
	Generation      uuid.UUID
	OperationID     uuid.UUID
	ControllerEpoch int64
	OperationSeq    int64
}

func (m MutationHeaders) Validate() error {
	if err := positive("controller_epoch", m.ControllerEpoch); err != nil {
		return err
	}
	return positive("operation_sequence", m.OperationSeq)
}

func (m MutationHeaders) ToHeaders() map[string]string {
	return map[string]string{
		"X-Object-ID":          m.ObjectID.String(),
		"X-Object-Generation":  m.Generation.String(),
		"X-Operation-ID":       m.OperationID.String(),
		"X-Controller-Epoch":   strconv.FormatInt(m.ControllerEpoch, 10),
		"X-Operation-Sequence": strconv.FormatInt(m.OperationSeq, 10),
	}
}

// ChunkReadHeaders carry the controller's expectations for a chunk read.
type ChunkReadHeaders struct {
	Generation  uuid.UUID
	SHA256      string
	LengthBytes int64
}

func (c ChunkReadHeaders) Validate() error {
	if err := ValidateSHA256(c.SHA256); err != nil {
		return err
	}
	return nonNeg("length_bytes", c.LengthBytes)
}

func (c ChunkReadHeaders) ToHeaders() map[string]string {
	return map[string]string{
		"X-Object-Generation": c.Generation.String(),
		"X-Chunk-SHA256":      c.SHA256,
		"X-Chunk-Length":      strconv.FormatInt(c.LengthBytes, 10),
	}
}

// ChunkPutHeaders add expected content identity to a mutation.
type ChunkPutHeaders struct {
	MutationHeaders
	SHA256      string
	LengthBytes int64
}

func (c ChunkPutHeaders) Validate() error {
	if err := c.MutationHeaders.Validate(); err != nil {
		return err
	}
	if err := ValidateSHA256(c.SHA256); err != nil {
		return err
	}
	return nonNeg("length_bytes", c.LengthBytes)
}

func (c ChunkPutHeaders) ToHeaders() map[string]string {
	h := c.MutationHeaders.ToHeaders()
	h["X-Chunk-SHA256"] = c.SHA256
	h["X-Chunk-Length"] = strconv.FormatInt(c.LengthBytes, 10)
	return h
}

// ---------- receipts ----------

type ChunkReceipt struct {
	ObjectID        uuid.UUID `json:"object_id"`
	Generation      uuid.UUID `json:"generation"`
	OperationID     uuid.UUID `json:"operation_id"`
	ControllerEpoch int64     `json:"controller_epoch"`
	OperationSeq    int64     `json:"operation_sequence"`
	WorkerID        string    `json:"worker_id"`
	StorageID       uuid.UUID `json:"storage_id"`
	BootID          uuid.UUID `json:"boot_id"`
	ChunkID         uuid.UUID `json:"chunk_id"`
	LengthBytes     int64     `json:"length_bytes"`
	SHA256          string    `json:"sha256"`
	Durable         bool      `json:"durable"`
}

func (c *ChunkReceipt) UnmarshalJSON(data []byte) error {
	type alias ChunkReceipt
	var a alias
	if err := strictUnmarshal(data, &a, "object_id", "generation", "operation_id", "controller_epoch",
		"operation_sequence", "worker_id", "storage_id", "boot_id", "chunk_id", "length_bytes",
		"sha256", "durable"); err != nil {
		return err
	}
	*c = ChunkReceipt(a)
	if !c.Durable {
		return errors.New("Durability must be boolean true")
	}
	if err := validateWorker(c.WorkerID); err != nil {
		return err
	}
	if err := positive("controller_epoch", c.ControllerEpoch); err != nil {
		return err
	}
	if err := positive("operation_sequence", c.OperationSeq); err != nil {
		return err
	}
	if err := ValidateSHA256(c.SHA256); err != nil {
		return err
	}
	return nonNeg("length_bytes", c.LengthBytes)
}

type TombstoneRequest struct {
	Generation      uuid.UUID `json:"generation"`
	OperationID     uuid.UUID `json:"operation_id"`
	ControllerEpoch int64     `json:"controller_epoch"`
	OperationSeq    int64     `json:"operation_sequence"`
}

func (t *TombstoneRequest) UnmarshalJSON(data []byte) error {
	type alias TombstoneRequest
	var a alias
	if err := strictUnmarshal(data, &a, "generation", "operation_id", "controller_epoch",
		"operation_sequence"); err != nil {
		return err
	}
	*t = TombstoneRequest(a)
	if err := positive("controller_epoch", t.ControllerEpoch); err != nil {
		return err
	}
	return positive("operation_sequence", t.OperationSeq)
}

type TombstoneReceipt struct {
	ObjectID        uuid.UUID `json:"object_id"`
	Generation      uuid.UUID `json:"generation"`
	OperationID     uuid.UUID `json:"operation_id"`
	ControllerEpoch int64     `json:"controller_epoch"`
	OperationSeq    int64     `json:"operation_sequence"`
	WorkerID        string    `json:"worker_id"`
	StorageID       uuid.UUID `json:"storage_id"`
	BootID          uuid.UUID `json:"boot_id"`
	CleanupComplete bool      `json:"cleanup_complete"`
}

func (t *TombstoneReceipt) UnmarshalJSON(data []byte) error {
	type alias TombstoneReceipt
	var a alias
	if err := strictUnmarshal(data, &a, "object_id", "generation", "operation_id", "controller_epoch",
		"operation_sequence", "worker_id", "storage_id", "boot_id", "cleanup_complete"); err != nil {
		return err
	}
	*t = TombstoneReceipt(a)
	if !t.CleanupComplete {
		return errors.New("Cleanup completion must be boolean true")
	}
	if err := validateWorker(t.WorkerID); err != nil {
		return err
	}
	if err := positive("controller_epoch", t.ControllerEpoch); err != nil {
		return err
	}
	return positive("operation_sequence", t.OperationSeq)
}

// ---------- object metadata ----------

type Checksum struct {
	Algorithm string `json:"algorithm"`
	Value     string `json:"value"`
}

func (c *Checksum) UnmarshalJSON(data []byte) error {
	type alias Checksum
	a := alias{Algorithm: "sha256"}
	if err := strictUnmarshal(data, &a, "value"); err != nil {
		return err
	}
	*c = Checksum(a)
	if c.Algorithm != "sha256" {
		return errors.New("unsupported checksum algorithm")
	}
	return ValidateSHA256(c.Value)
}

type ChunkMetadata struct {
	ChunkID   uuid.UUID `json:"chunk_id"`
	Ordinal   int64     `json:"ordinal"`
	SizeBytes int64     `json:"size_bytes"`
	SHA256    string    `json:"sha256"`
	Locations []string  `json:"locations"`
}

func (c ChunkMetadata) Validate() error {
	if err := nonNeg("ordinal", c.Ordinal); err != nil {
		return err
	}
	if err := positive("size_bytes", c.SizeBytes); err != nil {
		return err
	}
	if err := ValidateSHA256(c.SHA256); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, l := range c.Locations {
		if err := validateWorker(l); err != nil {
			return err
		}
		if seen[l] {
			return errors.New("Locations must be distinct workers")
		}
		seen[l] = true
	}
	return nil
}

func (c ChunkMetadata) MarshalJSON() ([]byte, error) {
	type alias ChunkMetadata
	if c.Locations == nil {
		c.Locations = []string{}
	}
	return json.Marshal(alias(c))
}

func (c *ChunkMetadata) UnmarshalJSON(data []byte) error {
	type alias ChunkMetadata
	var a alias
	if err := strictUnmarshal(data, &a, "chunk_id", "ordinal", "size_bytes", "sha256"); err != nil {
		return err
	}
	*c = ChunkMetadata(a)
	if c.Locations == nil {
		c.Locations = []string{}
	}
	return c.Validate()
}

type ObjectSummary struct {
	ObjectID    uuid.UUID `json:"object_id"`
	Name        string    `json:"name"`
	SizeBytes   int64     `json:"size_bytes"`
	ContentType string    `json:"content_type"`
}

func (o ObjectSummary) Validate() error {
	if o.Name == "" || o.ContentType == "" {
		return errors.New("name and content_type must not be empty")
	}
	return nonNeg("size_bytes", o.SizeBytes)
}

func (o *ObjectSummary) UnmarshalJSON(data []byte) error {
	type alias ObjectSummary
	var a alias
	if err := strictUnmarshal(data, &a, "object_id", "name", "size_bytes", "content_type"); err != nil {
		return err
	}
	*o = ObjectSummary(a)
	return o.Validate()
}

type ObjectMetadata struct {
	ObjectID         uuid.UUID       `json:"object_id"`
	Name             string          `json:"name"`
	SizeBytes        int64           `json:"size_bytes"`
	ContentType      string          `json:"content_type"`
	Generation       uuid.UUID       `json:"generation"`
	CreatedAt        UTCTime         `json:"created_at"`
	ModifiedAt       UTCTime         `json:"modified_at"`
	Checksum         Checksum        `json:"checksum"`
	ChunkSizeBytes   int64           `json:"chunk_size_bytes"`
	ChunkCount       int64           `json:"chunk_count"`
	MetadataRevision int64           `json:"metadata_revision"`
	CustomMetadata   map[string]any  `json:"custom_metadata"`
	Chunks           []ChunkMetadata `json:"chunks"`
}

func (o ObjectMetadata) Summary() ObjectSummary {
	return ObjectSummary{ObjectID: o.ObjectID, Name: o.Name, SizeBytes: o.SizeBytes, ContentType: o.ContentType}
}

// Validate enforces every manifest invariant.
func (o ObjectMetadata) Validate() error {
	if err := o.Summary().Validate(); err != nil {
		return err
	}
	if err := positive("chunk_size_bytes", o.ChunkSizeBytes); err != nil {
		return err
	}
	if err := nonNeg("chunk_count", o.ChunkCount); err != nil {
		return err
	}
	if err := positive("metadata_revision", o.MetadataRevision); err != nil {
		return err
	}
	if o.Checksum.Algorithm != "sha256" {
		return errors.New("unsupported checksum algorithm")
	}
	if err := ValidateSHA256(o.Checksum.Value); err != nil {
		return err
	}
	for _, c := range o.Chunks {
		if err := c.Validate(); err != nil {
			return err
		}
	}
	if o.ChunkCount != int64(len(o.Chunks)) {
		return errors.New("chunk_count does not match chunks")
	}
	for i, c := range o.Chunks {
		if c.Ordinal != int64(i) {
			return errors.New("Chunks must be ordered with contiguous ordinals from zero")
		}
	}
	ids := map[uuid.UUID]bool{}
	var total int64
	for _, c := range o.Chunks {
		if ids[c.ChunkID] {
			return errors.New("Chunk IDs must be unique")
		}
		ids[c.ChunkID] = true
		total += c.SizeBytes
	}
	if total != o.SizeBytes {
		return errors.New("Chunk lengths do not match object size")
	}
	for i, c := range o.Chunks {
		if i < len(o.Chunks)-1 && c.SizeBytes != o.ChunkSizeBytes {
			return errors.New("Only the final chunk may be smaller than chunk size")
		}
	}
	if n := len(o.Chunks); n > 0 && o.Chunks[n-1].SizeBytes > o.ChunkSizeBytes {
		return errors.New("Final chunk exceeds chunk size")
	}
	if len(o.Chunks) == 0 && o.Checksum.Value != EmptySHA256 {
		return errors.New("An empty object must have SHA-256 of empty bytes")
	}
	if o.ModifiedAt.Before(o.CreatedAt.Time) {
		return errors.New("Modification time precedes creation")
	}
	return nil
}

func (o ObjectMetadata) MarshalJSON() ([]byte, error) {
	type alias ObjectMetadata
	if o.CustomMetadata == nil {
		o.CustomMetadata = map[string]any{}
	}
	if o.Chunks == nil {
		o.Chunks = []ChunkMetadata{}
	}
	return json.Marshal(alias(o))
}

func (o *ObjectMetadata) UnmarshalJSON(data []byte) error {
	type alias ObjectMetadata
	a := alias{MetadataRevision: 1}
	if err := decodeWithNumbers(data, &a, "object_id", "name", "size_bytes", "content_type", "generation",
		"created_at", "modified_at", "checksum", "chunk_size_bytes", "chunk_count", "chunks"); err != nil {
		return err
	}
	*o = ObjectMetadata(a)
	if o.CustomMetadata == nil {
		o.CustomMetadata = map[string]any{}
	}
	if o.Chunks == nil {
		return errors.New("chunks must be a list")
	}
	return o.Validate()
}

// decodeWithNumbers is strictUnmarshal that keeps JSON numbers exact.
func decodeWithNumbers(data []byte, dst any, required ...string) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(data, &keys); err != nil || keys == nil {
		return errors.New("expected a JSON object")
	}
	for _, key := range required {
		if _, ok := keys[key]; !ok {
			return fmt.Errorf("missing field %q", key)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	return dec.Decode(dst)
}

type ObjectList struct {
	Objects []ObjectSummary `json:"objects"`
}

func (l ObjectList) MarshalJSON() ([]byte, error) {
	type alias ObjectList
	if l.Objects == nil {
		l.Objects = []ObjectSummary{}
	}
	return json.Marshal(alias(l))
}

func (l *ObjectList) UnmarshalJSON(data []byte) error {
	type alias ObjectList
	var a alias
	if err := strictUnmarshal(data, &a, "objects"); err != nil {
		return err
	}
	*l = ObjectList(a)
	if l.Objects == nil {
		return errors.New("objects must be a list")
	}
	return nil
}

// ---------- misc ----------

// HexSHA256 returns the lowercase hex digest of data.
func HexSHA256(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}
