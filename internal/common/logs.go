package common

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // SQLite driver (pure Go)
)

var (
	consoleMu  sync.Mutex
	consoleOut io.Writer = os.Stdout
)

// SetConsoleOutput redirects console events (used by tests).
func SetConsoleOutput(w io.Writer) io.Writer {
	consoleMu.Lock()
	defer consoleMu.Unlock()
	old := consoleOut
	consoleOut = w
	return old
}

// EmitConsole writes one formatted log line immediately.
func EmitConsole(component, level, eventType, message string) {
	level = strings.ToUpper(level)
	switch level {
	case "INFO", "WARNING", "ERROR", "CRITICAL":
	case "DEBUG":
		return // below the INFO threshold used by the service loggers
	default:
		level = "INFO"
	}
	stamp := time.Now().UTC().Format("2006-01-02T15:04:05.000") + "Z"
	consoleMu.Lock()
	defer consoleMu.Unlock()
	fmt.Fprintf(consoleOut, "[%s] [%s] [%s] %s | %s\n", stamp, level, component, eventType, message)
}

// CompactJSON encodes v as compact JSON without HTML escaping or a trailing newline.
func CompactJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// PrettyJSON encodes v with two-space indentation and without HTML escaping.
func PrettyJSON(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return fmt.Sprintf("%v", err)
	}
	return strings.TrimRight(buf.String(), "\n")
}

// pyStr renders a decoded JSON value the way Python's str() would for simple values.
func pyStr(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case string:
		return x
	case bool:
		return PyBool(x)
	case json.Number:
		return x.String()
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case string:
		return x != ""
	case bool:
		return x
	case json.Number:
		return x.String() != "0"
	case int64:
		return x != 0
	case float64:
		return x != 0
	}
	return true
}

func get(entry map[string]any, key string, def any) any {
	if v, ok := entry[key]; ok {
		return v
	}
	return def
}

// FormatLogEntry renders one event-log row.
func FormatLogEntry(entry map[string]any) string {
	var tags []string
	if truthy(entry["worker_id"]) {
		tags = append(tags, "worker="+pyStr(entry["worker_id"]))
	}
	if truthy(entry["source_worker_id"]) {
		tags = append(tags, "src="+pyStr(entry["source_worker_id"]))
	}
	if truthy(entry["destination_worker_id"]) {
		tags = append(tags, "dst="+pyStr(entry["destination_worker_id"]))
	}
	if truthy(entry["object_id"]) {
		tags = append(tags, "obj="+pyStr(entry["object_id"]))
	}
	if truthy(entry["chunk_id"]) {
		tags = append(tags, "chunk="+pyStr(entry["chunk_id"]))
	}
	suffix := ""
	if len(tags) > 0 {
		suffix = " (" + strings.Join(tags, ", ") + ")"
	}
	prefix := ""
	if id, ok := entry["log_id"]; ok && id != nil {
		prefix = "#" + pyStr(id) + " "
	}
	level := pyStr(get(entry, "level", "INFO"))
	for len(level) < 7 {
		level += " "
	}
	return fmt.Sprintf("%s[%s] [%s] [%s] %s: %s%s", prefix, pyStr(get(entry, "timestamp", "")), level,
		pyStr(get(entry, "component", "")), pyStr(get(entry, "event_type", "")),
		pyStr(get(entry, "message", "")), suffix)
}

// FormatLogsText renders many rows or a placeholder when none exist.
func FormatLogsText(entries []map[string]any) string {
	if len(entries) == 0 {
		return "No log entries found."
	}
	lines := make([]string, len(entries))
	for i, e := range entries {
		lines[i] = FormatLogEntry(e)
	}
	return strings.Join(lines, "\n")
}

// FormatRepairEntry renders one chunk_repairs row.
func FormatRepairEntry(entry map[string]any) string {
	src := "local-recovery"
	if truthy(entry["source_worker_id"]) {
		src = pyStr(entry["source_worker_id"])
	}
	return fmt.Sprintf("#%s [%s] CHUNK REPAIRED: chunk=%s object=%s destination=%s source=%s reason=%s op_seq=%s",
		pyStr(get(entry, "repair_id", "")), pyStr(get(entry, "repaired_at", "")),
		pyStr(get(entry, "chunk_id", "")), pyStr(get(entry, "object_id", "")),
		pyStr(get(entry, "destination_worker_id", "")), src,
		pyStr(get(entry, "reason", "")), pyStr(get(entry, "operation_sequence", "")))
}

// FormatRepairsText renders many repair rows or a placeholder.
func FormatRepairsText(entries []map[string]any) string {
	if len(entries) == 0 {
		return "No repair records found."
	}
	lines := make([]string, len(entries))
	for i, e := range entries {
		lines[i] = FormatRepairEntry(e)
	}
	return strings.Join(lines, "\n")
}

// ScanRows converts every row into a column-name map (like Python's dict(row)).
func ScanRows(rows *sql.Rows) ([]map[string]any, error) {
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for rows.Next() {
		values := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(cols))
		for i, c := range cols {
			if b, ok := values[i].([]byte); ok {
				values[i] = string(b)
			}
			row[c] = values[i]
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// ParseDetails decodes a JSON "details" column in place when possible.
func ParseDetails(row map[string]any) {
	if s, ok := row["details"].(string); ok {
		var parsed any
		if err := json.Unmarshal([]byte(s), &parsed); err == nil {
			row["details"] = parsed
		}
	}
}

func reverse(rows []map[string]any) {
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
}

func readOnlyDSN(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	u := url.URL{Scheme: "file", Path: abs}
	return u.String() + "?mode=ro&_pragma=busy_timeout(5000)", nil
}

// OpenReadOnly opens an SQLite file without the ability to modify it.
func OpenReadOnly(path string) (*sql.DB, error) {
	dsn, err := readOnlyDSN(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func tableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query("SELECT name FROM pragma_table_info('" + table + "')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

// LogFilter selects event-log rows.
type LogFilter struct {
	Limit     int
	Level     string
	EventType string
	ObjectID  string
	ChunkID   string
	WorkerID  string
	Component string
}

// SQLQuerier is implemented by *sql.DB and *sql.Conn.
type SQLQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

var (
	// ControllerEventLogCols names the filterable optional columns on controller event_logs.
	ControllerEventLogCols = map[string]bool{
		"object_id":             true,
		"chunk_id":              true,
		"component":             true,
		"worker_id":             true,
		"source_worker_id":      true,
		"destination_worker_id": true,
	}
	// WorkerEventLogCols names the filterable optional columns on worker event_logs.
	WorkerEventLogCols = map[string]bool{
		"object_id": true,
		"chunk_id":  true,
		"component": true,
		"worker_id": true,
	}
)

// ClampLimit restricts a query row limit to [1, 10000].
func ClampLimit(limit int) int {
	if limit > 10_000 {
		limit = 10_000
	}
	if limit < 1 {
		limit = 1
	}
	return limit
}

// QueryEventLogs queries event_logs using q and returns parsed rows in chronological order.
func QueryEventLogs(ctx context.Context, q SQLQuerier, f LogFilter, cols map[string]bool) ([]map[string]any, error) {
	var clauses []string
	var params []any
	if f.Level != "" {
		clauses = append(clauses, "level = ?")
		params = append(params, strings.ToUpper(f.Level))
	}
	if f.EventType != "" {
		clauses = append(clauses, "event_type = ?")
		params = append(params, f.EventType)
	}
	if f.ObjectID != "" && cols["object_id"] {
		clauses = append(clauses, "object_id = ?")
		params = append(params, f.ObjectID)
	}
	if f.ChunkID != "" && cols["chunk_id"] {
		clauses = append(clauses, "chunk_id = ?")
		params = append(params, f.ChunkID)
	}
	if f.Component != "" && cols["component"] {
		clauses = append(clauses, "component LIKE ?")
		params = append(params, "%"+f.Component+"%")
	}
	if f.WorkerID != "" {
		if cols["source_worker_id"] && cols["destination_worker_id"] && cols["worker_id"] {
			clauses = append(clauses, "(worker_id = ? OR source_worker_id = ? OR destination_worker_id = ?)")
			params = append(params, f.WorkerID, f.WorkerID, f.WorkerID)
		} else if cols["worker_id"] {
			clauses = append(clauses, "worker_id = ?")
			params = append(params, f.WorkerID)
		}
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	params = append(params, ClampLimit(f.Limit))
	rows, err := q.QueryContext(ctx, "SELECT * FROM event_logs "+where+" ORDER BY log_id DESC LIMIT ?", params...)
	if err != nil {
		return nil, err
	}
	result, err := ScanRows(rows)
	if err != nil {
		return nil, err
	}
	reverse(result)
	for _, row := range result {
		ParseDetails(row)
	}
	if result == nil {
		result = []map[string]any{}
	}
	return result, nil
}

// ReadSQLiteLogs reads event_logs directly from a controller or worker database.
func ReadSQLiteLogs(dbPath string, f LogFilter) ([]map[string]any, error) {
	db, err := OpenReadOnly(dbPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	cols, err := tableColumns(db, "event_logs")
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return []map[string]any{}, nil
	}
	return QueryEventLogs(context.Background(), db, f, cols)
}

// RepairFilter selects chunk_repairs rows.
type RepairFilter struct {
	Limit    int
	ObjectID string
	ChunkID  string
	WorkerID string
}

// QueryChunkRepairs queries chunk_repairs using q and returns rows in chronological order.
func QueryChunkRepairs(ctx context.Context, q SQLQuerier, f RepairFilter) ([]map[string]any, error) {
	var clauses []string
	var params []any
	if f.ObjectID != "" {
		clauses = append(clauses, "object_id = ?")
		params = append(params, f.ObjectID)
	}
	if f.ChunkID != "" {
		clauses = append(clauses, "chunk_id = ?")
		params = append(params, f.ChunkID)
	}
	if f.WorkerID != "" {
		clauses = append(clauses, "(source_worker_id = ? OR destination_worker_id = ?)")
		params = append(params, f.WorkerID, f.WorkerID)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	params = append(params, ClampLimit(f.Limit))
	rows, err := q.QueryContext(ctx, "SELECT * FROM chunk_repairs "+where+" ORDER BY repair_id DESC LIMIT ?", params...)
	if err != nil {
		return nil, err
	}
	result, err := ScanRows(rows)
	if err != nil {
		return nil, err
	}
	reverse(result)
	if result == nil {
		result = []map[string]any{}
	}
	return result, nil
}

// ReadSQLiteRepairs reads chunk_repairs directly from a controller database.
func ReadSQLiteRepairs(dbPath string, f RepairFilter) ([]map[string]any, error) {
	db, err := OpenReadOnly(dbPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	cols, err := tableColumns(db, "chunk_repairs")
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return []map[string]any{}, nil
	}
	return QueryChunkRepairs(context.Background(), db, f)
}

// SortLogs orders merged log rows by (timestamp, log_id).
func SortLogs(logs []map[string]any) {
	sort.SliceStable(logs, func(i, j int) bool {
		ti, tj := pyStr(logs[i]["timestamp"]), pyStr(logs[j]["timestamp"])
		if ti != tj {
			return ti < tj
		}
		return numeric(logs[i]["log_id"]) < numeric(logs[j]["log_id"])
	})
}

func numeric(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	case json.Number:
		f, _ := x.Float64()
		return f
	}
	return 0
}

// RunLogsCLI is the offline log viewer (`logs` binary); it returns the process exit code.
func RunLogsCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: logs [--db DB] [--repairs] [--limit N] [--level LEVEL] [--event-type TYPE] "+
			"[--object-id ID] [--chunk-id ID] [--worker ID] [--component TEXT] [--format text|json]")
		fmt.Fprintln(stderr, "Inspect and print SQLite event logs or repair records directly from a controller or worker DB.")
		fs.PrintDefaults()
	}
	db := fs.String("db", ".local-data/controller/metadata.sqlite3", "Path to controller metadata.sqlite3 or worker catalog.sqlite3")
	repairs := fs.Bool("repairs", false, "Show chunk_repairs table instead of event_logs")
	limit := fs.Int("limit", 100, "Maximum number of entries to show (default: 100)")
	level := fs.String("level", "", "Filter logs by level (INFO, WARNING, ERROR)")
	eventType := fs.String("event-type", "", "Filter logs by event_type (e.g. CHUNK_REPAIRED)")
	objectID := fs.String("object-id", "", "Filter by object_id")
	chunkID := fs.String("chunk-id", "", "Filter by chunk_id")
	worker := fs.String("worker", "", "Filter by worker_id")
	component := fs.String("component", "", "Filter by component substring")
	format := fs.String("format", "text", "Output format (default: text)")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 || (*format != "text" && *format != "json") {
		fmt.Fprintln(stderr, "logs: invalid arguments")
		return 2
	}
	if _, err := os.Stat(*db); err != nil {
		fmt.Fprintf(stderr, "Error: database not found at %s\n", *db)
		return 1
	}
	if *repairs {
		rows, err := ReadSQLiteRepairs(*db, RepairFilter{Limit: *limit, ObjectID: *objectID, ChunkID: *chunkID, WorkerID: *worker})
		if err != nil {
			fmt.Fprintf(stderr, "Error reading SQLite logs: %v\n", err)
			return 1
		}
		if *format == "json" {
			fmt.Fprintln(stdout, PrettyJSON(map[string]any{"count": len(rows), "repairs": rows}))
		} else {
			fmt.Fprintln(stdout, FormatRepairsText(rows))
		}
		return 0
	}
	rows, err := ReadSQLiteLogs(*db, LogFilter{Limit: *limit, Level: *level, EventType: *eventType,
		ObjectID: *objectID, ChunkID: *chunkID, WorkerID: *worker, Component: *component})
	if err != nil {
		fmt.Fprintf(stderr, "Error reading SQLite logs: %v\n", err)
		return 1
	}
	if *format == "json" {
		fmt.Fprintln(stdout, PrettyJSON(map[string]any{"count": len(rows), "logs": rows}))
	} else {
		fmt.Fprintln(stdout, FormatLogsText(rows))
	}
	return 0
}
