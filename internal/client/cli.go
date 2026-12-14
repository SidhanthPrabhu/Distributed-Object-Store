// Package client implements the object store CLI and HTTP client helpers.
package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

const (
	objectsPath = "/api/v1/objects"
	blockSize   = 64 * 1024
)

var (
	sha256HexRe     = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	contentLengthRe = regexp.MustCompile(`^[0-9]{1,19}$`)
	digitsRe        = regexp.MustCompile(`^[0-9]+$`)
)

type cliUsageError struct{ msg string }

func (e cliUsageError) Error() string { return e.msg }

type clientError struct{ msg string }

func (e clientError) Error() string { return e.msg }

type flagSpec struct {
	name       string
	takesValue bool
}

type parsedCommand struct {
	baseURL        string
	timeout        float64
	command        string
	file           string
	objectID       uuid.UUID
	output         string
	sha256         string
	hasSHA256      bool
	metadata       map[string]any
	hasMetadata    bool
	limit          int
	level          string
	eventType      string
	filterObjectID *uuid.UUID
	filterChunkID  *uuid.UUID
	worker         string
	component      string
	includeWorkers bool
	format         string
}

func validateControllerOrigin(raw string) (string, error) {
	if _, err := common.NormalizeOrigin(raw); err != nil {
		return "", cliUsageError{"controller URL must be an HTTP(S) origin without credentials"}
	}
	return raw, nil
}

func validatePositiveSeconds(raw string) (float64, error) {
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || !(v > 0) {
		return 0, cliUsageError{"timeout must be a positive number of seconds"}
	}
	return v, nil
}

func validateSHA256Hex(raw string) (string, error) {
	if !sha256HexRe.MatchString(raw) {
		return "", cliUsageError{"expected a 64-digit SHA-256 hex digest"}
	}
	return strings.ToLower(raw), nil
}

func validateMetadataJSON(raw string) (map[string]any, error) {
	m, err := common.ParseCustomMetadata([]byte(raw))
	if err != nil {
		return nil, cliUsageError{"metadata must be a JSON object with finite values"}
	}
	return m, nil
}

func printGlobalUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: client [-h] [--url URL] [--timeout TIMEOUT] {upload,download,patch,metadata,inspect,delete,list,health,status,logs,repairs} ...")
	fmt.Fprintln(w, "\nExercise the controller's public object and inspection APIs.")
	fmt.Fprintln(w, "\noptions:")
	fmt.Fprintln(w, "  -h, --help         show this help message and exit")
	fmt.Fprintln(w, "  --url URL          controller origin (default: OBJECT_STORE_URL or http://127.0.0.1:8000)")
	fmt.Fprintln(w, "  --timeout TIMEOUT  HTTP timeout in seconds (default: 30)")
}

func printCommandUsage(w io.Writer, cmd string) {
	switch cmd {
	case "upload":
		fmt.Fprintln(w, "usage: client upload [-h] [--metadata METADATA] file")
	case "download":
		fmt.Fprintln(w, "usage: client download [-h] [--sha256 SHA256] object_id output")
	case "patch":
		fmt.Fprintln(w, "usage: client patch [-h] object_id metadata")
	case "metadata", "inspect", "delete":
		fmt.Fprintf(w, "usage: client %s [-h] object_id\n", cmd)
	case "list", "health", "status":
		fmt.Fprintf(w, "usage: client %s [-h]\n", cmd)
	case "logs":
		fmt.Fprintln(w, "usage: client logs [-h] [--limit LIMIT] [--level LEVEL] [--event-type EVENT_TYPE] [--object-id OBJECT_ID] [--chunk-id CHUNK_ID] [--worker WORKER] [--component COMPONENT] [--include-workers] [--format {text,json}]")
	case "repairs":
		fmt.Fprintln(w, "usage: client repairs [-h] [--limit LIMIT] [--object-id OBJECT_ID] [--chunk-id CHUNK_ID] [--worker WORKER] [--format {text,json}]")
	}
}

func commandSpecs(cmd string) ([]flagSpec, bool) {
	switch cmd {
	case "upload":
		return []flagSpec{{name: "--metadata", takesValue: true}}, true
	case "download":
		return []flagSpec{{name: "--sha256", takesValue: true}}, true
	case "patch", "metadata", "inspect", "delete", "list", "health", "status":
		return nil, true
	case "logs":
		return []flagSpec{
			{name: "--limit", takesValue: true},
			{name: "--level", takesValue: true},
			{name: "--event-type", takesValue: true},
			{name: "--object-id", takesValue: true},
			{name: "--chunk-id", takesValue: true},
			{name: "--worker", takesValue: true},
			{name: "--component", takesValue: true},
			{name: "--include-workers", takesValue: false},
			{name: "--format", takesValue: true},
		}, true
	case "repairs":
		return []flagSpec{
			{name: "--limit", takesValue: true},
			{name: "--object-id", takesValue: true},
			{name: "--chunk-id", takesValue: true},
			{name: "--worker", takesValue: true},
			{name: "--format", takesValue: true},
		}, true
	default:
		return nil, false
	}
}

func parseSubcommandArgs(specs []flagSpec, rest []string) (map[string]string, map[string]bool, []string, bool, error) {
	specMap := make(map[string]flagSpec, len(specs))
	for _, s := range specs {
		specMap[s.name] = s
	}
	values := map[string]string{}
	bools := map[string]bool{}
	var pos []string
	afterDash := false
	for i := 0; i < len(rest); i++ {
		arg := rest[i]
		if afterDash {
			pos = append(pos, arg)
			continue
		}
		if arg == "--" {
			afterDash = true
			continue
		}
		if arg == "-h" || arg == "--help" {
			return nil, nil, nil, true, nil
		}
		if strings.HasPrefix(arg, "--") {
			name, val, hasEq := strings.Cut(arg, "=")
			spec, ok := specMap[name]
			if !ok {
				return nil, nil, nil, false, cliUsageError{fmt.Sprintf("unrecognized arguments: %s", arg)}
			}
			if !spec.takesValue {
				if hasEq {
					return nil, nil, nil, false, cliUsageError{fmt.Sprintf("argument %s: ignored explicit argument %q", name, val)}
				}
				bools[name] = true
				continue
			}
			if hasEq {
				values[name] = val
			} else {
				if i+1 >= len(rest) {
					return nil, nil, nil, false, cliUsageError{fmt.Sprintf("argument %s: expected one argument", name)}
				}
				i++
				values[name] = rest[i]
			}
			continue
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			return nil, nil, nil, false, cliUsageError{fmt.Sprintf("unrecognized arguments: %s", arg)}
		}
		pos = append(pos, arg)
	}
	return values, bools, pos, false, nil
}

func parseArgs(args []string, stdout, stderr io.Writer) (parsedCommand, bool, int) {
	out := parsedCommand{timeout: 30.0, limit: 100, format: "text"}
	var rawURL string
	hasURL := false
	subIdx := -1

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-h" || arg == "--help" {
			printGlobalUsage(stdout)
			return out, true, 0
		}
		if arg == "--" {
			if i+1 < len(args) {
				subIdx = i + 1
			}
			break
		}
		if strings.HasPrefix(arg, "--") {
			name, val, hasEq := strings.Cut(arg, "=")
			switch name {
			case "--url":
				if !hasEq {
					if i+1 >= len(args) {
						fmt.Fprintln(stderr, "error: argument --url: expected one argument")
						return out, false, 2
					}
					i++
					val = args[i]
				}
				rawURL = val
				hasURL = true
			case "--timeout":
				if !hasEq {
					if i+1 >= len(args) {
						fmt.Fprintln(stderr, "error: argument --timeout: expected one argument")
						return out, false, 2
					}
					i++
					val = args[i]
				}
				t, err := validatePositiveSeconds(val)
				if err != nil {
					fmt.Fprintf(stderr, "error: %v\n", err)
					return out, false, 2
				}
				out.timeout = t
			default:
				fmt.Fprintf(stderr, "error: unrecognized arguments: %s\n", arg)
				return out, false, 2
			}
			continue
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			fmt.Fprintf(stderr, "error: unrecognized arguments: %s\n", arg)
			return out, false, 2
		}
		subIdx = i
		break
	}

	if !hasURL {
		if envURL, ok := os.LookupEnv("OBJECT_STORE_URL"); ok {
			rawURL = envURL
		} else {
			rawURL = "http://127.0.0.1:8000"
		}
	}
	origin, err := validateControllerOrigin(rawURL)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return out, false, 2
	}
	out.baseURL = strings.TrimRight(origin, "/")

	if subIdx < 0 {
		printGlobalUsage(stderr)
		fmt.Fprintln(stderr, "error: the following arguments are required: command")
		return out, false, 2
	}

	cmd := args[subIdx]
	specs, known := commandSpecs(cmd)
	if !known {
		fmt.Fprintf(stderr, "error: invalid choice: %q\n", cmd)
		return out, false, 2
	}
	out.command = cmd

	values, bools, pos, help, err := parseSubcommandArgs(specs, args[subIdx+1:])
	if err != nil {
		printCommandUsage(stderr, cmd)
		fmt.Fprintf(stderr, "error: %v\n", err)
		return out, false, 2
	}
	if help {
		printCommandUsage(stdout, cmd)
		return out, true, 0
	}

	if err := populateCommand(&out, values, bools, pos); err != nil {
		printCommandUsage(stderr, cmd)
		fmt.Fprintf(stderr, "error: %v\n", err)
		return out, false, 2
	}
	return out, false, 0
}

func populateCommand(out *parsedCommand, values map[string]string, bools map[string]bool, pos []string) error {
	switch out.command {
	case "upload":
		if len(pos) != 1 {
			return cliUsageError{"expected 1 positional argument: file"}
		}
		out.file = pos[0]
		if raw, ok := values["--metadata"]; ok {
			m, err := validateMetadataJSON(raw)
			if err != nil {
				return err
			}
			out.metadata = m
			out.hasMetadata = true
		}
	case "download":
		if len(pos) != 2 {
			return cliUsageError{"expected 2 positional arguments: object_id output"}
		}
		id, err := uuid.Parse(pos[0])
		if err != nil {
			return cliUsageError{fmt.Sprintf("invalid object_id: %v", err)}
		}
		out.objectID = id
		out.output = pos[1]
		if raw, ok := values["--sha256"]; ok {
			digest, err := validateSHA256Hex(raw)
			if err != nil {
				return err
			}
			out.sha256 = digest
			out.hasSHA256 = true
		}
	case "patch":
		if len(pos) != 2 {
			return cliUsageError{"expected 2 positional arguments: object_id metadata"}
		}
		id, err := uuid.Parse(pos[0])
		if err != nil {
			return cliUsageError{fmt.Sprintf("invalid object_id: %v", err)}
		}
		out.objectID = id
		m, err := validateMetadataJSON(pos[1])
		if err != nil {
			return err
		}
		out.metadata = m
		out.hasMetadata = true
	case "metadata", "inspect", "delete":
		if len(pos) != 1 {
			return cliUsageError{"expected 1 positional argument: object_id"}
		}
		id, err := uuid.Parse(pos[0])
		if err != nil {
			return cliUsageError{fmt.Sprintf("invalid object_id: %v", err)}
		}
		out.objectID = id
	case "list", "health", "status":
		if len(pos) != 0 {
			return cliUsageError{"unexpected positional arguments"}
		}
	case "logs", "repairs":
		if len(pos) != 0 {
			return cliUsageError{"unexpected positional arguments"}
		}
		if raw, ok := values["--limit"]; ok {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return cliUsageError{fmt.Sprintf("invalid --limit: %v", err)}
			}
			out.limit = n
		}
		if raw, ok := values["--object-id"]; ok {
			id, err := uuid.Parse(raw)
			if err != nil {
				return cliUsageError{fmt.Sprintf("invalid --object-id: %v", err)}
			}
			out.filterObjectID = &id
		}
		if raw, ok := values["--chunk-id"]; ok {
			id, err := uuid.Parse(raw)
			if err != nil {
				return cliUsageError{fmt.Sprintf("invalid --chunk-id: %v", err)}
			}
			out.filterChunkID = &id
		}
		out.worker = values["--worker"]
		if raw, ok := values["--format"]; ok {
			if raw != "text" && raw != "json" {
				return cliUsageError{"--format must be 'text' or 'json'"}
			}
			out.format = raw
		}
		if out.command == "logs" {
			out.level = values["--level"]
			out.eventType = values["--event-type"]
			out.component = values["--component"]
			out.includeWorkers = bools["--include-workers"]
		}
	}
	return nil
}

func reasonPhrase(resp *http.Response) string {
	prefix := strconv.Itoa(resp.StatusCode)
	if s := strings.TrimSpace(strings.TrimPrefix(resp.Status, prefix)); s != "" {
		return s
	}
	return http.StatusText(resp.StatusCode)
}

func expect(resp *http.Response, expected int) ([]byte, error) {
	if err := expectStreamStatus(resp, expected); err != nil {
		return nil, err
	}
	return io.ReadAll(resp.Body)
}

func expectStreamStatus(resp *http.Response, expected int) error {
	if resp.StatusCode == expected {
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	var env common.ErrorEnvelope
	if err := common.DecodeModel(body, &env); err == nil {
		return clientError{fmt.Sprintf("HTTP %d %s: %s (request %s)",
			resp.StatusCode, env.Error.Code, env.Error.Message, env.Error.RequestID)}
	}
	return clientError{fmt.Sprintf("HTTP %d %s; expected %d", resp.StatusCode, reasonPhrase(resp), expected)}
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, clientError{"Expected a JSON object from the controller"}
	}
	obj, ok := v.(map[string]any)
	if !ok || obj == nil {
		return nil, clientError{"Expected a JSON object from the controller"}
	}
	return obj, nil
}

func uploadObject(httpClient *http.Client, baseURL, filePath string, metadata map[string]any, hasMetadata bool) (common.ObjectMetadata, error) {
	var zero common.ObjectMetadata
	f, err := os.Open(filePath)
	if err != nil {
		return zero, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return zero, err
	}
	if info.IsDir() {
		return zero, fmt.Errorf("Is a directory: %s", filePath)
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	writeErrCh := make(chan error, 1)
	go func() {
		var wErr error
		defer func() {
			if closeErr := mw.Close(); wErr == nil && closeErr != nil {
				wErr = closeErr
			}
			_ = pw.CloseWithError(wErr)
			writeErrCh <- wErr
		}()
		part, err := mw.CreateFormFile("file", filepath.Base(filePath))
		if err != nil {
			wErr = err
			return
		}
		if _, err := io.Copy(part, f); err != nil {
			wErr = err
			return
		}
		if hasMetadata {
			encoded, err := common.CompactJSON(metadata)
			if err != nil {
				wErr = err
				return
			}
			field, err := mw.CreateFormField("metadata")
			if err != nil {
				wErr = err
				return
			}
			if _, err := field.Write(encoded); err != nil {
				wErr = err
				return
			}
		}
	}()

	req, err := http.NewRequest(http.MethodPost, baseURL+objectsPath, pr)
	if err != nil {
		_ = pr.Close()
		<-writeErrCh
		return zero, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := httpClient.Do(req)
	_ = pr.Close()
	writeErr := <-writeErrCh
	if err != nil {
		if writeErr != nil && !errors.Is(writeErr, io.ErrClosedPipe) {
			return zero, writeErr
		}
		return zero, err
	}
	defer resp.Body.Close()
	if writeErr != nil && !errors.Is(writeErr, io.ErrClosedPipe) {
		return zero, writeErr
	}

	body, err := expect(resp, http.StatusCreated)
	if err != nil {
		return zero, err
	}
	var out common.ObjectMetadata
	if err := common.DecodeModel(body, &out); err != nil {
		return zero, err
	}
	return out, nil
}

type downloadResult struct {
	Path                  string  `json:"path"`
	SizeBytes             int64   `json:"size_bytes"`
	SHA256                string  `json:"sha256"`
	UsedRepairedChunks    *bool   `json:"used_repaired_chunks,omitempty"`
	Message               *string `json:"message,omitempty"`
	DownloadLogID         *int64  `json:"download_log_id,omitempty"`
	ChunkSources          any     `json:"chunk_sources,omitempty"`
	ChunkSourcesTruncated *bool   `json:"chunk_sources_truncated,omitempty"`
}

func headerValue(h http.Header, name string) (string, bool) {
	if vals := h.Values(name); len(vals) > 0 {
		return vals[0], true
	}
	for k, vals := range h {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0], true
		}
	}
	return "", false
}

func downloadObject(httpClient *http.Client, pathURL, output, expectedHash string, hasExpectedHash bool) (downloadResult, error) {
	var zero downloadResult
	if _, err := os.Stat(output); err == nil {
		return zero, clientError{fmt.Sprintf("Output already exists: %s", output)}
	} else if !os.IsNotExist(err) {
		return zero, err
	}

	req, err := http.NewRequest(http.MethodGet, pathURL, nil)
	if err != nil {
		return zero, err
	}
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := httpClient.Do(req)
	if err != nil {
		return zero, err
	}
	defer resp.Body.Close()

	if err := expectStreamStatus(resp, http.StatusOK); err != nil {
		return zero, err
	}

	lengthStr := resp.Header.Get("Content-Length")
	if !contentLengthRe.MatchString(lengthStr) {
		return zero, clientError{"Download response has an invalid Content-Length"}
	}
	expectedSize, err := strconv.ParseInt(lengthStr, 10, 64)
	if err != nil {
		return zero, clientError{"Download response has an invalid Content-Length"}
	}

	usedRepairedHdr, hasUsedRepaired := headerValue(resp.Header, "X-Download-Used-Repaired-Chunk")
	summaryHdr, hasSummary := headerValue(resp.Header, "X-Download-Summary")
	logIDHdr, hasLogID := headerValue(resp.Header, "X-Download-Log-ID")
	sourcesHdr, hasSources := headerValue(resp.Header, "X-Download-Chunk-Sources")
	truncatedHdr, hasTruncated := headerValue(resp.Header, "X-Download-Chunk-Sources-Truncated")

	tmpFile, err := os.CreateTemp(filepath.Dir(output), ".object-download-*")
	if err != nil {
		return zero, err
	}
	tempPath := tmpFile.Name()
	cleanupTemp := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanupTemp {
			_ = os.Remove(tempPath)
		}
	}()

	hasher := sha256.New()
	buf := make([]byte, blockSize)
	var size int64
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			size += int64(n)
			if size > expectedSize {
				return zero, clientError{"Download size does not match Content-Length"}
			}
			if _, err := tmpFile.Write(buf[:n]); err != nil {
				return zero, err
			}
			_, _ = hasher.Write(buf[:n])
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return zero, readErr
		}
	}
	if size != expectedSize {
		return zero, clientError{"Download size does not match Content-Length"}
	}

	actualHash := hex.EncodeToString(hasher.Sum(nil))
	if hasExpectedHash && actualHash != expectedHash {
		return zero, clientError{"Download SHA-256 does not match the expected digest"}
	}

	if err := tmpFile.Sync(); err != nil {
		return zero, err
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return zero, err
	}
	tmpFile = nil

	// Publish the verified file atomically and refuse an existing destination.
	if err := os.Link(tempPath, output); err != nil {
		return zero, err
	}
	_ = os.Remove(tempPath)
	cleanupTemp = false

	res := downloadResult{
		Path:      output,
		SizeBytes: size,
		SHA256:    actualHash,
	}
	if hasUsedRepaired {
		b := strings.ToLower(usedRepairedHdr) == "true"
		res.UsedRepairedChunks = &b
	}
	if hasSummary {
		res.Message = &summaryHdr
	}
	if hasLogID && digitsRe.MatchString(logIDHdr) {
		if n, err := strconv.ParseInt(logIDHdr, 10, 64); err == nil {
			res.DownloadLogID = &n
		}
	}
	if hasSources {
		dec := json.NewDecoder(strings.NewReader(sourcesHdr))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err == nil {
			if _, tail := dec.Token(); tail == io.EOF {
				res.ChunkSources = parsed
			}
		}
	} else if hasTruncated && truncatedHdr == "true" {
		b := true
		res.ChunkSourcesTruncated = &b
	}
	return res, nil
}

type inspectResult struct {
	ObjectID   uuid.UUID              `json:"object_id"`
	Name       string                 `json:"name"`
	Checksum   common.Checksum        `json:"checksum"`
	ChunkCount int64                  `json:"chunk_count"`
	Chunks     []common.ChunkMetadata `json:"chunks"`
}

func (r inspectResult) MarshalJSON() ([]byte, error) {
	type alias inspectResult
	if r.Chunks == nil {
		r.Chunks = []common.ChunkMetadata{}
	}
	return json.Marshal(alias(r))
}

func doJSONGet(httpClient *http.Client, fullURL string) (map[string]any, error) {
	resp, err := httpClient.Get(fullURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := expect(resp, http.StatusOK)
	if err != nil {
		return nil, err
	}
	return decodeJSONObject(body)
}

func extractRows(body map[string]any, key string) []map[string]any {
	raw, ok := body[key]
	if !ok || raw == nil {
		return nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil
	}
	rows := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if m, ok := item.(map[string]any); ok {
			rows = append(rows, m)
		}
	}
	return rows
}

func execute(httpClient *http.Client, cmd parsedCommand) (any, error) {
	objectURL := cmd.baseURL + objectsPath
	if cmd.objectID != uuid.Nil {
		objectURL = fmt.Sprintf("%s%s/%s", cmd.baseURL, objectsPath, cmd.objectID)
	}
	switch cmd.command {
	case "upload":
		return uploadObject(httpClient, cmd.baseURL, cmd.file, cmd.metadata, cmd.hasMetadata)
	case "download":
		return downloadObject(httpClient, objectURL, cmd.output, cmd.sha256, cmd.hasSHA256)
	case "list":
		resp, err := httpClient.Get(cmd.baseURL + objectsPath)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		body, err := expect(resp, http.StatusOK)
		if err != nil {
			return nil, err
		}
		var list common.ObjectList
		if err := common.DecodeModel(body, &list); err != nil {
			return nil, err
		}
		return list, nil
	case "patch":
		payload, err := common.CompactJSON(cmd.metadata)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequest(http.MethodPatch, objectURL+"/metadata", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		body, err := expect(resp, http.StatusOK)
		if err != nil {
			return nil, err
		}
		var meta common.ObjectMetadata
		if err := common.DecodeModel(body, &meta); err != nil {
			return nil, err
		}
		return meta, nil
	case "metadata", "inspect":
		resp, err := httpClient.Get(objectURL + "/metadata")
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		body, err := expect(resp, http.StatusOK)
		if err != nil {
			return nil, err
		}
		var meta common.ObjectMetadata
		if err := common.DecodeModel(body, &meta); err != nil {
			return nil, err
		}
		if cmd.command == "inspect" {
			return inspectResult{
				ObjectID:   meta.ObjectID,
				Name:       meta.Name,
				Checksum:   meta.Checksum,
				ChunkCount: meta.ChunkCount,
				Chunks:     meta.Chunks,
			}, nil
		}
		return meta, nil
	case "delete":
		req, err := http.NewRequest(http.MethodDelete, objectURL, nil)
		if err != nil {
			return nil, err
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if _, err := expect(resp, http.StatusNoContent); err != nil {
			return nil, err
		}
		return map[string]any{"object_id": cmd.objectID.String(), "deleted": true}, nil
	case "health":
		return doJSONGet(httpClient, cmd.baseURL+"/health/ready")
	case "status":
		return doJSONGet(httpClient, cmd.baseURL+"/api/v1/admin/status")
	case "logs":
		q := url.Values{}
		q.Set("limit", strconv.Itoa(cmd.limit))
		if cmd.level != "" {
			q.Set("level", cmd.level)
		}
		if cmd.eventType != "" {
			q.Set("event_type", cmd.eventType)
		}
		if cmd.filterObjectID != nil {
			q.Set("object_id", cmd.filterObjectID.String())
		}
		if cmd.filterChunkID != nil {
			q.Set("chunk_id", cmd.filterChunkID.String())
		}
		if cmd.worker != "" {
			q.Set("worker_id", cmd.worker)
		}
		if cmd.component != "" {
			q.Set("component", cmd.component)
		}
		if cmd.includeWorkers {
			q.Set("include_workers", "true")
		}
		return doJSONGet(httpClient, cmd.baseURL+"/api/v1/admin/logs?"+q.Encode())
	case "repairs":
		q := url.Values{}
		q.Set("limit", strconv.Itoa(cmd.limit))
		if cmd.filterObjectID != nil {
			q.Set("object_id", cmd.filterObjectID.String())
		}
		if cmd.filterChunkID != nil {
			q.Set("chunk_id", cmd.filterChunkID.String())
		}
		if cmd.worker != "" {
			q.Set("worker_id", cmd.worker)
		}
		return doJSONGet(httpClient, cmd.baseURL+"/api/v1/admin/repairs?"+q.Encode())
	}
	return nil, clientError{"Unknown client command"}
}

// Run executes the client CLI and returns the process exit code.
func Run(args []string, transport http.RoundTripper, stdout, stderr io.Writer) int {
	cmd, handled, exitCode := parseArgs(args, stdout, stderr)
	if handled || exitCode != 0 {
		return exitCode
	}

	rt := transport
	if rt == nil {
		rt = &http.Transport{Proxy: nil}
	}
	httpClient := &http.Client{
		Timeout:       time.Duration(cmd.timeout * float64(time.Second)),
		Transport:     rt,
		CheckRedirect: common.NoRedirect,
	}

	result, err := execute(httpClient, cmd)
	if err != nil {
		if errors.Is(err, common.ErrValidation) {
			fmt.Fprintln(stderr, "Error: controller response does not match the API contract")
		} else {
			fmt.Fprintf(stderr, "Error: %v\n", err)
		}
		return 1
	}

	var output string
	switch {
	case cmd.command == "logs" && cmd.format == "text":
		body, _ := result.(map[string]any)
		output = common.FormatLogsText(extractRows(body, "logs"))
	case cmd.command == "repairs" && cmd.format == "text":
		body, _ := result.(map[string]any)
		output = common.FormatRepairsText(extractRows(body, "repairs"))
	default:
		output = common.PrettyJSON(result)
	}
	fmt.Fprintln(stdout, output)
	return 0
}
