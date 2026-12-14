package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"course-distributed-object-store/internal/common"
)

// AppOption configures optional dependencies for NewApp.
type AppOption func(*App)

// WithTransport injects a custom http.RoundTripper for outbound worker HTTP calls.
func WithTransport(rt http.RoundTripper) AppOption {
	return func(a *App) {
		a.transport = rt
	}
}

// WithStoreFactory overrides MetadataStore construction (used in tests).
func WithStoreFactory(fn func(string) (*MetadataStore, error)) AppOption {
	return func(a *App) {
		if fn != nil {
			a.storeFactory = fn
		}
	}
}

// WithHTTPClientFactory overrides outbound http.Client construction (used in tests).
func WithHTTPClientFactory(fn func(common.ControllerConfig, http.RoundTripper) (*http.Client, error)) AppOption {
	return func(a *App) {
		if fn != nil {
			a.clientFactory = fn
		}
	}
}

// WithRegistryClock overrides the WorkerRegistry monotonic clock (used in tests).
func WithRegistryClock(fn func() float64) AppOption {
	return func(a *App) {
		a.registryClock = fn
	}
}

// App hosts the controller lifecycle, background maintenance loop, and HTTP API handler.
type App struct {
	cfg           common.ControllerConfig
	transport     http.RoundTripper
	storeFactory  func(string) (*MetadataStore, error)
	clientFactory func(common.ControllerConfig, http.RoundTripper) (*http.Client, error)
	registryClock func() float64

	router  *common.Router
	handler http.Handler

	mu           sync.Mutex
	started      bool
	closed       bool
	clientClosed bool
	store        *MetadataStore
	httpClient   *http.Client
	registry     *WorkerRegistry
	transfers    *Transfers

	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

// NewApp constructs a controller App without performing any database or file side effects until Start.
func NewApp(cfg common.ControllerConfig, opts ...AppOption) *App {
	a := &App{
		cfg:          cfg,
		storeFactory: NewMetadataStore,
		clientFactory: func(c common.ControllerConfig, rt http.RoundTripper) (*http.Client, error) {
			return NewWorkerHTTPClient(c, rt), nil
		},
		router: &common.Router{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	a.registerRoutes()
	a.handler = common.WithRequestID(a.router)
	return a
}

// Config returns the controller configuration.
func (a *App) Config() common.ControllerConfig {
	return a.cfg
}

// Router returns the underlying router.
func (a *App) Router() *common.Router {
	return a.router
}

// Handler returns the HTTP handler wrapped with request-ID correlation and panic recovery.
func (a *App) Handler() http.Handler {
	return a.handler
}

// Store returns the initialized MetadataStore, or nil before Start.
func (a *App) Store() *MetadataStore {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.store
}

// Registry returns the initialized WorkerRegistry, or nil before Start.
func (a *App) Registry() *WorkerRegistry {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.registry
}

// Transfers returns the initialized Transfers coordinator, or nil before Start.
func (a *App) Transfers() *Transfers {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.transfers
}

// HTTPClient returns the outbound worker HTTP client, or nil before Start.
func (a *App) HTTPClient() *http.Client {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.httpClient
}

// ClientClosed reports whether the outbound HTTP client has been closed.
func (a *App) ClientClosed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.clientClosed
}

// Start opens the metadata store, initializes worker HTTP/registry/transfers, aborts interrupted uploads,
// and launches the background maintenance goroutine.
func (a *App) Start(ctx context.Context) error {
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return errors.New("controller app already started")
	}
	a.mu.Unlock()

	store, err := a.storeFactory(a.cfg.DatabasePath)
	if err != nil {
		return err
	}

	client, err := a.clientFactory(a.cfg, a.transport)
	if err != nil {
		_ = store.Close()
		return err
	}

	registry := NewWorkerRegistry(store, a.cfg, a.registryClock)
	transfers := NewTransfers(store, registry, client, a.cfg)

	if err := store.AbortInterruptedUploads(common.WorkerIDs[:]); err != nil {
		client.CloseIdleConnections()
		_ = store.Close()
		return err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())

	a.mu.Lock()
	a.store = store
	a.httpClient = client
	a.registry = registry
	a.transfers = transfers
	a.bgCancel = bgCancel
	a.started = true
	a.closed = false
	a.clientClosed = false
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		transfers.Run(bgCtx)
	}()
	a.mu.Unlock()

	if ctx != nil && ctx.Err() != nil {
		_ = a.Close()
		return ctx.Err()
	}
	return nil
}

// Close stops the background loop, closes idle HTTP connections, and closes the metadata store.
func (a *App) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	cancel := a.bgCancel
	client := a.httpClient
	store := a.store
	if client != nil {
		a.clientClosed = true
	}
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	a.bgWG.Wait()
	if client != nil {
		client.CloseIdleConnections()
	}
	if store != nil {
		return store.Close()
	}
	return nil
}

func (a *App) registerRoutes() {
	a.router.Handle("GET", "/health/live", a.handleLive)
	a.router.Handle("GET", "/health/ready", a.handleReady)
	a.router.Handle("POST", "/internal/workers/register", a.handleRegister)
	a.router.Handle("POST", "/internal/workers/heartbeat", a.handleHeartbeat)
	a.router.Handle("POST", "/api/v1/objects", a.handleUpload)
	a.router.Handle("GET", "/api/v1/objects", a.handleListObjects)
	a.router.Handle("GET", "/api/v1/objects/{object_id}", a.handleDownload)
	a.router.Handle("GET", "/api/v1/objects/{object_id}/metadata", a.handleGetMetadata)
	a.router.Handle("PATCH", "/api/v1/objects/{object_id}/metadata", a.handlePatchMetadata)
	a.router.Handle("DELETE", "/api/v1/objects/{object_id}", a.handleDelete)
	a.router.Handle("GET", "/api/v1/admin/status", a.handleAdminStatus)
	a.router.Handle("GET", "/api/v1/admin/logs", a.handleAdminLogs)
	a.router.Handle("GET", "/api/v1/admin/repairs", a.handleAdminRepairs)
}

func (a *App) requireReadyState() (*MetadataStore, *WorkerRegistry, *Transfers, *http.Client, error) {
	a.mu.Lock()
	store := a.store
	registry := a.registry
	transfers := a.transfers
	client := a.httpClient
	clientClosed := a.clientClosed
	a.mu.Unlock()

	if store == nil || store.Closed() || client == nil || clientClosed || registry == nil || transfers == nil {
		return nil, nil, nil, nil, common.NewAPIError(503, "controller_unavailable", "Controller resources are not ready")
	}
	return store, registry, transfers, client, nil
}

func (a *App) handleLive(w http.ResponseWriter, r *http.Request, _ common.Params) {
	common.WriteJSON(w, http.StatusOK, map[string]any{"status": "live"})
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request, _ common.Params) {
	store, registry, _, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if err := store.Ping(); err != nil {
		common.WriteAPIError(w, r, common.NewAPIError(503, "controller_unavailable", "Controller resources are not ready"))
		return
	}
	eligible, err := registry.EligibleWorkerIDs()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if len(eligible) < a.cfg.ReplicationFactor {
		common.WriteAPIError(w, r, common.NewAPIError(503, "storage_unavailable", "Waiting for reconciled storage workers"))
		return
	}
	common.WriteJSON(w, http.StatusOK, map[string]any{
		"status":           "ready",
		"controller_epoch": store.Epoch(),
	})
}

func (a *App) handleRegister(w http.ResponseWriter, r *http.Request, _ common.Params) {
	_, registry, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	var identity common.WorkerRegistration
	if err := common.DecodeBody(r, &identity); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	res, err := registry.Register(identity)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	transfers.Wake()
	common.WriteJSON(w, http.StatusOK, res)
}

func (a *App) handleHeartbeat(w http.ResponseWriter, r *http.Request, _ common.Params) {
	_, registry, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	var msg common.WorkerHeartbeat
	if err := common.DecodeBody(r, &msg); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	res, err := registry.Heartbeat(msg)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	transfers.Wake()
	common.WriteJSON(w, http.StatusOK, res)
}

type boundedBodyReader struct {
	r   io.Reader
	rem int64
}

func (b *boundedBodyReader) Read(p []byte) (int, error) {
	if b.rem <= 0 {
		var one [1]byte
		n, err := b.r.Read(one[:])
		if n > 0 {
			return 0, common.InvalidRequest()
		}
		if err == io.EOF {
			return 0, io.EOF
		}
		return 0, err
	}
	if int64(len(p)) > b.rem {
		p = p[:b.rem]
	}
	n, err := b.r.Read(p)
	b.rem -= int64(n)
	return n, err
}

func (a *App) handleUpload(w http.ResponseWriter, r *http.Request, _ common.Params) {
	_, _, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/form-data" || params["boundary"] == "" {
		common.WriteAPIError(w, r, common.InvalidRequest())
		return
	}

	limited := &boundedBodyReader{
		r:   r.Body,
		rem: a.cfg.UploadMaxBytes + 64*1024,
	}
	mr := multipart.NewReader(limited, params["boundary"])

	var spoolFile *os.File
	defer func() {
		if spoolFile != nil {
			_ = spoolFile.Close()
		}
	}()

	seenFile := false
	seenMeta := false
	var filename, fileCT string
	metadata := map[string]any{}

	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			common.WriteAPIError(w, r, common.InvalidRequest())
			return
		}

		name := part.FormName()
		switch name {
		case "file":
			_, dispParams, dispErr := mime.ParseMediaType(part.Header.Get("Content-Disposition"))
			fn, hasFilename := dispParams["filename"]
			if seenFile || dispErr != nil || !hasFilename {
				_ = part.Close()
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			fileCT = part.Header.Get("Content-Type")
			if strings.ContainsAny(fileCT, "\r\n") {
				_ = part.Close()
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			seenFile = true
			filename = fn

			f, err := defaultNewTempFile(a.cfg.TemporaryDirectory)
			if err != nil {
				_ = part.Close()
				common.WriteAPIError(w, r, unavailableErr("temporary_storage_unavailable", "Upload temporary storage failed"))
				return
			}
			spoolFile = f

			written, copyErr := io.Copy(spoolFile, io.LimitReader(part, a.cfg.UploadMaxBytes+1))
			_ = part.Close()
			if copyErr != nil {
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			if written > a.cfg.UploadMaxBytes {
				common.WriteAPIError(w, r, common.NewAPIError(400, "invalid_request", "Upload exceeds configured size limit"))
				return
			}

		case "metadata":
			if seenMeta {
				_ = part.Close()
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			seenMeta = true
			metaBytes, readErr := common.ReadBounded(part, 64*1024)
			_ = part.Close()
			if readErr != nil {
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			parsed, parseErr := common.ParseCustomMetadata(metaBytes)
			if parseErr != nil {
				common.WriteAPIError(w, r, common.InvalidRequest())
				return
			}
			metadata = parsed

		default:
			_ = part.Close()
			common.WriteAPIError(w, r, common.InvalidRequest())
			return
		}
	}

	if !seenFile {
		common.WriteAPIError(w, r, common.InvalidRequest())
		return
	}
	if _, err := spoolFile.Seek(0, io.SeekStart); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}

	manifest, err := transfers.Upload(r.Context(), spoolFile, filename, fileCT, metadata)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusCreated, manifest)
}

func (a *App) handleListObjects(w http.ResponseWriter, r *http.Request, _ common.Params) {
	store, _, _, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	objs, err := store.ListObjects()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, common.ObjectList{Objects: objs})
}

func (a *App) handleDownload(w http.ResponseWriter, r *http.Request, p common.Params) {
	_, _, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	oid, err := common.ParseUUIDParam(p["object_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	dl, err := transfers.Download(r.Context(), oid)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	defer dl.Close()
	_ = dl.WriteToResponse(w)
}

func (a *App) handleGetMetadata(w http.ResponseWriter, r *http.Request, p common.Params) {
	store, _, _, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	oid, err := common.ParseUUIDParam(p["object_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	manifest, err := store.GetManifest(oid, false)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, manifest)
}

func (a *App) handlePatchMetadata(w http.ResponseWriter, r *http.Request, p common.Params) {
	store, _, _, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	oid, err := common.ParseUUIDParam(p["object_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if common.MediaType(r) != "application/json" {
		common.WriteAPIError(w, r, common.InvalidRequest())
		return
	}
	body, err := common.ReadBody(r, 64*1024)
	if err != nil {
		common.WriteAPIError(w, r, common.InvalidRequest())
		return
	}
	updates, err := common.ParseCustomMetadata(body)
	if err != nil {
		common.WriteAPIError(w, r, common.InvalidRequest())
		return
	}
	manifest, err := store.PatchMetadata(oid, updates)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, manifest)
}

func (a *App) handleDelete(w http.ResponseWriter, r *http.Request, p common.Params) {
	_, _, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	oid, err := common.ParseUUIDParam(p["object_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if err := transfers.Delete(r.Context(), oid); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *App) handleAdminStatus(w http.ResponseWriter, r *http.Request, _ common.Params) {
	_, _, transfers, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	status, err := transfers.Repairs().Status()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, status)
}

func (a *App) handleAdminLogs(w http.ResponseWriter, r *http.Request, _ common.Params) {
	store, _, _, client, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	q := r.URL.Query()
	limit, err := common.ParseLimitParam(q)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	includeWorkers := false
	if raw := q.Get("include_workers"); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			common.WriteAPIError(w, r, common.InvalidRequest())
			return
		}
		includeWorkers = b
	}

	filter := common.LogFilter{
		Limit:     limit,
		Level:     q.Get("level"),
		EventType: q.Get("event_type"),
		ObjectID:  q.Get("object_id"),
		ChunkID:   q.Get("chunk_id"),
		WorkerID:  q.Get("worker_id"),
		Component: q.Get("component"),
	}
	logs, err := store.QueryLogs(filter)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}

	if includeWorkers {
		targets := make([]string, 0, len(common.WorkerIDs))
		if common.IsValidWorkerID(filter.WorkerID) {
			targets = append(targets, filter.WorkerID)
		} else {
			targets = append(targets, common.WorkerIDs[:]...)
		}

		params := url.Values{}
		params.Set("limit", strconv.Itoa(limit))
		if filter.Level != "" {
			params.Set("level", filter.Level)
		}
		if filter.EventType != "" {
			params.Set("event_type", filter.EventType)
		}
		if filter.ObjectID != "" {
			params.Set("object_id", filter.ObjectID)
		}
		if filter.ChunkID != "" {
			params.Set("chunk_id", filter.ChunkID)
		}
		if filter.Component != "" {
			params.Set("component", filter.Component)
		}

		var workerLogs []map[string]any
		for _, wid := range targets {
			reqCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			reqURL := fmt.Sprintf("%s/internal/workers/%s/logs?%s", a.cfg.WorkerAddresses[wid], wid, params.Encode())
			req, reqErr := http.NewRequestWithContext(reqCtx, "GET", reqURL, nil)
			if reqErr != nil {
				cancel()
				continue
			}
			resp, respErr := client.Do(req)
			if respErr != nil {
				cancel()
				continue
			}
			body, readErr := common.ReadBounded(resp.Body, 16<<20)
			_ = resp.Body.Close()
			cancel()
			if readErr != nil || resp.StatusCode != http.StatusOK {
				continue
			}
			var payload struct {
				Logs []map[string]any `json:"logs"`
			}
			dec := json.NewDecoder(bytes.NewReader(body))
			dec.UseNumber()
			if err := dec.Decode(&payload); err != nil {
				continue
			}
			for _, entry := range payload.Logs {
				if entry == nil {
					continue
				}
				if _, ok := entry["worker_id"]; !ok || entry["worker_id"] == nil {
					entry["worker_id"] = wid
				}
				workerLogs = append(workerLogs, entry)
			}
		}

		combined := make([]map[string]any, 0, len(logs)+len(workerLogs))
		combined = append(combined, logs...)
		combined = append(combined, workerLogs...)
		common.SortLogs(combined)
		if len(combined) > limit {
			combined = combined[len(combined)-limit:]
		}
		logs = combined
	}

	if logs == nil {
		logs = []map[string]any{}
	}
	common.WriteJSON(w, http.StatusOK, map[string]any{
		"count": len(logs),
		"logs":  logs,
	})
}

func (a *App) handleAdminRepairs(w http.ResponseWriter, r *http.Request, _ common.Params) {
	store, _, _, _, err := a.requireReadyState()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	q := r.URL.Query()
	limit, err := common.ParseLimitParam(q)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	repairs, err := store.ListRepairs(common.RepairFilter{
		Limit:    limit,
		ObjectID: q.Get("object_id"),
		ChunkID:  q.Get("chunk_id"),
		WorkerID: q.Get("worker_id"),
	})
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if repairs == nil {
		repairs = []map[string]any{}
	}
	common.WriteJSON(w, http.StatusOK, map[string]any{
		"count":   len(repairs),
		"repairs": repairs,
	})
}
