package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"course-distributed-object-store/internal/common"
)

func writeJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func sha256File(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

type workerSnapshotEntry struct {
	Sequence int64  `json:"sequence"`
	State    string `json:"state"`
	Digest   string `json:"digest"`
}

func runWorkerSnapshot(objectID string) error {
	db, err := common.OpenReadOnly("/data/catalog.sqlite3")
	if err != nil {
		return err
	}
	defer db.Close()

	rows, err := db.Query("SELECT chunk_id, operation_sequence, state FROM placements WHERE object_id = ?", objectID)
	if err != nil {
		return err
	}
	defer rows.Close()

	result := map[string]workerSnapshotEntry{}
	for rows.Next() {
		var cid, state string
		var seq int64
		if err := rows.Scan(&cid, &seq, &state); err != nil {
			return err
		}
		chunkPath := filepath.Join("/data/chunks", cid+".bin")
		info, err := os.Stat(chunkPath)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		_, digest, err := sha256File(chunkPath)
		if err != nil {
			return err
		}
		result[cid] = workerSnapshotEntry{Sequence: seq, State: state, Digest: digest}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return writeJSON(result)
}

type a4SnapshotInput struct {
	ObjectID string   `json:"object_id"`
	Chunks   []string `json:"chunks"`
}

type a4FileInfo struct {
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

type a4SnapshotOutput struct {
	Operations []map[string]any      `json:"operations"`
	Tombstones []map[string]any      `json:"tombstones"`
	Placements []map[string]any      `json:"placements"`
	Files      map[string]a4FileInfo `json:"files"`
}

func runA4Snapshot() error {
	var in a4SnapshotInput
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		return err
	}
	chunkSet := make(map[string]bool, len(in.Chunks))
	for _, cid := range in.Chunks {
		chunkSet[cid] = true
	}

	db, err := common.OpenReadOnly("/data/catalog.sqlite3")
	if err != nil {
		return err
	}
	defer db.Close()

	opRowsRaw, err := db.Query("SELECT * FROM operations ORDER BY operation_sequence")
	if err != nil {
		return err
	}
	allOps, err := common.ScanRows(opRowsRaw)
	if err != nil {
		return err
	}
	ops := make([]map[string]any, 0)
	for _, row := range allOps {
		if cid, ok := row["chunk_id"].(string); ok && chunkSet[cid] {
			ops = append(ops, row)
		}
	}

	tombRowsRaw, err := db.Query("SELECT * FROM object_tombstones WHERE object_id = ?", in.ObjectID)
	if err != nil {
		return err
	}
	tombstones, err := common.ScanRows(tombRowsRaw)
	if err != nil {
		return err
	}
	if tombstones == nil {
		tombstones = []map[string]any{}
	}

	placeRowsRaw, err := db.Query("SELECT * FROM placements WHERE object_id = ?", in.ObjectID)
	if err != nil {
		return err
	}
	placements, err := common.ScanRows(placeRowsRaw)
	if err != nil {
		return err
	}
	if placements == nil {
		placements = []map[string]any{}
	}
	for _, row := range placements {
		delete(row, "last_verified_at")
	}

	files := map[string]a4FileInfo{}
	chunksDir := "/data/chunks"
	if _, statErr := os.Stat(chunksDir); statErr == nil {
		err = filepath.WalkDir(chunksDir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				return nil
			}
			info, err := d.Info()
			if err != nil || !info.Mode().IsRegular() {
				return nil
			}
			matched := false
			for _, cid := range in.Chunks {
				if strings.Contains(d.Name(), cid) {
					matched = true
					break
				}
			}
			if !matched {
				return nil
			}
			size, digest, err := sha256File(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel("/data", path)
			if err != nil {
				return err
			}
			files[filepath.ToSlash(rel)] = a4FileInfo{SizeBytes: size, SHA256: digest}
			return nil
		})
		if err != nil {
			return err
		}
	}

	return writeJSON(a4SnapshotOutput{
		Operations: ops,
		Tombstones: tombstones,
		Placements: placements,
		Files:      files,
	})
}

func runReportCount(chunkID, workerID string) error {
	db, err := common.OpenReadOnly("/data/metadata.sqlite3")
	if err != nil {
		return err
	}
	defer db.Close()

	var count int64
	if err := db.QueryRow("SELECT count(*) FROM integrity_reports WHERE chunk_id = ? AND worker_id = ?",
		chunkID, workerID).Scan(&count); err != nil {
		return err
	}
	fmt.Println(count)
	return nil
}

func runTombstoneIntent(objectID string) error {
	db, err := common.OpenReadOnly("/data/metadata.sqlite3")
	if err != nil {
		return err
	}
	defer db.Close()

	rows, err := db.Query("SELECT operations.* FROM tombstones JOIN operations USING(operation_id) WHERE tombstones.object_id = ?", objectID)
	if err != nil {
		return err
	}
	result, err := common.ScanRows(rows)
	if err != nil {
		return err
	}
	if len(result) == 0 {
		return errors.New("tombstone intent not found")
	}
	return writeJSON(result[0])
}

type workerHTTPInput struct {
	Worker  string            `json:"worker"`
	Path    string            `json:"path"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Body    *string           `json:"body"`
}

func runWorkerHTTP() error {
	var in workerHTTPInput
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		return err
	}
	method := in.Method
	if method == "" {
		method = http.MethodGet
	}
	var bodyReader io.Reader
	if in.Body != nil {
		decoded, err := base64.StdEncoding.DecodeString(*in.Body)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(decoded)
	}
	req, err := http.NewRequest(method, "http://"+in.Worker+":8000"+in.Path, bodyReader)
	if err != nil {
		return err
	}
	for k, v := range in.Headers {
		req.Header.Set(k, v)
	}

	client := &http.Client{
		Timeout:       5 * time.Second,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: common.NoRedirect,
	}
	resp, err := client.Do(req)
	if err != nil {
		return writeJSON(map[string]any{"transport_error": err.Error()})
	}
	defer resp.Body.Close()

	rawBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return writeJSON(map[string]any{"transport_error": err.Error()})
	}
	var data any
	if len(rawBody) > 0 {
		dec := json.NewDecoder(bytes.NewReader(rawBody))
		dec.UseNumber()
		if err := dec.Decode(&data); err != nil {
			return err
		}
	}
	return writeJSON(map[string]any{"status": resp.StatusCode, "data": data})
}

type fireForgetInput struct {
	ObjectID          string `json:"object_id"`
	Generation        string `json:"generation"`
	OperationID       string `json:"operation_id"`
	ControllerEpoch   int64  `json:"controller_epoch"`
	OperationSequence int64  `json:"operation_sequence"`
}

func runFireForgetTombstone() error {
	var in fireForgetInput
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		return err
	}
	payload := map[string]any{
		"generation":         in.Generation,
		"operation_id":       in.OperationID,
		"controller_epoch":   in.ControllerEpoch,
		"operation_sequence": in.OperationSequence,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	header := fmt.Sprintf(
		"POST /internal/objects/%s/tombstone HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
		in.ObjectID, len(body),
	)
	msg := append([]byte(header), body...)

	deadline := time.Now().Add(15 * time.Second)
	var conn net.Conn
	for {
		conn, err = net.DialTimeout("tcp", "127.0.0.1:8000", 5*time.Second)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}

	func() {
		defer conn.Close()
		var writeErr error
		for sent := 0; sent < len(msg); {
			n, wErr := conn.Write(msg[sent:])
			sent += n
			if wErr != nil {
				writeErr = wErr
				break
			}
		}
		if tcpConn, ok := conn.(*net.TCPConn); ok {
			_ = tcpConn.CloseWrite()
		}
		if writeErr != nil {
			err = writeErr
		}
	}()
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{"sent": true})
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: inspect-db <worker-snapshot|a4-snapshot|report-count|tombstone-intent|worker-http|fire-forget-tombstone> ...")
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "worker-snapshot":
		if len(os.Args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db worker-snapshot <object_id>")
			os.Exit(2)
		}
		err = runWorkerSnapshot(os.Args[2])
	case "a4-snapshot":
		if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db a4-snapshot")
			os.Exit(2)
		}
		err = runA4Snapshot()
	case "report-count":
		if len(os.Args) != 4 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db report-count <chunk_id> <worker_id>")
			os.Exit(2)
		}
		err = runReportCount(os.Args[2], os.Args[3])
	case "tombstone-intent":
		if len(os.Args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db tombstone-intent <object_id>")
			os.Exit(2)
		}
		err = runTombstoneIntent(os.Args[2])
	case "worker-http":
		if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db worker-http")
			os.Exit(2)
		}
		err = runWorkerHTTP()
	case "fire-forget-tombstone":
		if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: inspect-db fire-forget-tombstone")
			os.Exit(2)
		}
		err = runFireForgetTombstone()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
