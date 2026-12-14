package worker

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/common"
)

const binaryMediaType = "application/octet-stream"

// AppOption configures optional dependencies on an App instance.
type AppOption func(*appOptions)

type appOptions struct {
	transport         http.RoundTripper
	initialRetryDelay time.Duration
	maxRetryDelay     time.Duration
	requestTimeout    time.Duration
}

// WithHTTPTransport sets a custom RoundTripper on the worker's outbound HTTP client.
func WithHTTPTransport(rt http.RoundTripper) AppOption {
	return func(o *appOptions) { o.transport = rt }
}

// WithInitialRetryDelay overrides the initial membership retry delay.
func WithInitialRetryDelay(d time.Duration) AppOption {
	return func(o *appOptions) { o.initialRetryDelay = d }
}

// WithMaxRetryDelay overrides the maximum membership retry delay.
func WithMaxRetryDelay(d time.Duration) AppOption {
	return func(o *appOptions) { o.maxRetryDelay = d }
}

// WithRequestTimeout overrides the membership HTTP request timeout.
func WithRequestTimeout(d time.Duration) AppOption {
	return func(o *appOptions) { o.requestTimeout = d }
}

// App wires the worker ChunkStore, Membership lifecycle, background scanner, and HTTP routes.
type App struct {
	cfg        WorkerConfig
	store      *ChunkStore
	httpClient *http.Client
	membership *Membership
	handler    http.Handler

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed bool
}

// NewApp initializes the worker's ChunkStore, optional Membership client, and HTTP handler.
func NewApp(cfg WorkerConfig, opts ...AppOption) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var o appOptions
	for _, opt := range opts {
		opt(&o)
	}
	store, err := NewChunkStore(cfg)
	if err != nil {
		return nil, err
	}

	transport := o.transport
	if transport == nil {
		// trust_env=False equivalent: do not read proxy settings from environment.
		transport = &http.Transport{}
	}
	httpClient := &http.Client{
		Transport:     transport,
		CheckRedirect: common.NoRedirect,
	}

	var membership *Membership
	if cfg.ControllerURL != "" {
		membership = NewMembership(store, httpClient, cfg.ControllerURL)
		if o.initialRetryDelay > 0 {
			membership.InitialRetryDelay = o.initialRetryDelay
		}
		if o.maxRetryDelay > 0 {
			membership.MaxRetryDelay = o.maxRetryDelay
		}
		if o.requestTimeout > 0 {
			membership.RequestTimeout = o.requestTimeout
		}
	}

	app := &App{
		cfg:        cfg,
		store:      store,
		httpClient: httpClient,
		membership: membership,
	}
	app.handler = common.WithRequestID(app.buildRouter())
	return app, nil
}

// Start launches the background membership and placement-scanning goroutines if ControllerURL is set.
func (a *App) Start(ctx context.Context) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.cancel != nil || a.membership == nil {
		return
	}
	bgCtx, cancel := context.WithCancel(ctx)
	a.cancel = cancel
	interval := time.Duration(a.cfg.ScanIntervalSeconds * float64(time.Second))
	if interval <= 0 {
		interval = time.Millisecond
	}
	a.wg.Add(2)
	go func() {
		defer a.wg.Done()
		a.membership.Run(bgCtx)
	}()
	go func() {
		defer a.wg.Done()
		scanPlacements(bgCtx, a.store, interval)
	}()
}

// Close cancels background goroutines, waits for them to finish, and closes the store.
func (a *App) Close() error {
	a.mu.Lock()
	a.closed = true
	cancel := a.cancel
	a.cancel = nil
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	a.wg.Wait()
	if a.httpClient != nil {
		a.httpClient.CloseIdleConnections()
	}
	return a.store.Close()
}

// Handler returns the HTTP handler for the worker API.
func (a *App) Handler() http.Handler { return a.handler }

// Store returns the underlying ChunkStore.
func (a *App) Store() *ChunkStore { return a.store }

// Membership returns the worker's Membership manager (nil if ControllerURL is empty).
func (a *App) Membership() *Membership { return a.membership }

// HTTPClient returns the outbound HTTP client used for controller communication.
func (a *App) HTTPClient() *http.Client { return a.httpClient }

func scanPlacements(ctx context.Context, store *ChunkStore, interval time.Duration) {
	for {
		t := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		err := store.ScanOnce()
		if err != nil {
			if _, ok := common.AsAPIError(err); ok {
				if !store.ScanDegraded() {
					log.Printf("Worker scan could not persist progress or a fault")
				}
				store.SetScanDegraded(true)
				continue
			}
		}
		store.SetScanDegraded(false)
	}
}

func singleHeader(r *http.Request, name string) (string, error) {
	vals := r.Header.Values(name)
	if len(vals) != 1 {
		return "", common.InvalidRequest()
	}
	return vals[0], nil
}

func parseUUIDHeader(r *http.Request, name string) (uuid.UUID, error) {
	val, err := singleHeader(r, name)
	if err != nil {
		return uuid.UUID{}, err
	}
	id, err := uuid.Parse(val)
	if err != nil {
		return uuid.UUID{}, common.InvalidRequest()
	}
	return id, nil
}

func parseDecimalInt64Header(r *http.Request, name string) (int64, error) {
	val, err := singleHeader(r, name)
	if err != nil {
		return 0, err
	}
	if len(val) == 0 || len(val) > 19 {
		return 0, common.InvalidRequest()
	}
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			return 0, common.InvalidRequest()
		}
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, common.InvalidRequest()
	}
	return n, nil
}

func headerErr() error {
	return common.NewAPIError(http.StatusBadRequest, "invalid_request", "Invalid or missing chunk headers")
}

func parseMutationHeaders(r *http.Request) (common.MutationHeaders, error) {
	objectID, err := parseUUIDHeader(r, "X-Object-ID")
	if err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	generation, err := parseUUIDHeader(r, "X-Object-Generation")
	if err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	operationID, err := parseUUIDHeader(r, "X-Operation-ID")
	if err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	epoch, err := parseDecimalInt64Header(r, "X-Controller-Epoch")
	if err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	seq, err := parseDecimalInt64Header(r, "X-Operation-Sequence")
	if err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	h := common.MutationHeaders{
		ObjectID:        objectID,
		Generation:      generation,
		OperationID:     operationID,
		ControllerEpoch: epoch,
		OperationSeq:    seq,
	}
	if err := h.Validate(); err != nil {
		return common.MutationHeaders{}, headerErr()
	}
	return h, nil
}

func parseReadHeaders(r *http.Request) (common.ChunkReadHeaders, error) {
	generation, err := parseUUIDHeader(r, "X-Object-Generation")
	if err != nil {
		return common.ChunkReadHeaders{}, headerErr()
	}
	digest, err := singleHeader(r, "X-Chunk-SHA256")
	if err != nil {
		return common.ChunkReadHeaders{}, headerErr()
	}
	length, err := parseDecimalInt64Header(r, "X-Chunk-Length")
	if err != nil {
		return common.ChunkReadHeaders{}, headerErr()
	}
	h := common.ChunkReadHeaders{
		Generation:  generation,
		SHA256:      digest,
		LengthBytes: length,
	}
	if err := h.Validate(); err != nil {
		return common.ChunkReadHeaders{}, headerErr()
	}
	return h, nil
}

func parsePutHeaders(r *http.Request) (common.ChunkPutHeaders, error) {
	mut, err := parseMutationHeaders(r)
	if err != nil {
		return common.ChunkPutHeaders{}, err
	}
	digest, err := singleHeader(r, "X-Chunk-SHA256")
	if err != nil {
		return common.ChunkPutHeaders{}, headerErr()
	}
	length, err := parseDecimalInt64Header(r, "X-Chunk-Length")
	if err != nil {
		return common.ChunkPutHeaders{}, headerErr()
	}
	h := common.ChunkPutHeaders{
		MutationHeaders: mut,
		SHA256:          digest,
		LengthBytes:     length,
	}
	if err := h.Validate(); err != nil {
		return common.ChunkPutHeaders{}, headerErr()
	}
	return h, nil
}

func (a *App) buildRouter() *common.Router {
	rt := &common.Router{}
	rt.Handle(http.MethodGet, "/health/live", a.handleLive)
	rt.Handle(http.MethodGet, "/health/ready", a.handleReady)
	rt.Handle(http.MethodPut, "/internal/chunks/{chunk_id}", a.handlePut)
	rt.Handle(http.MethodGet, "/internal/chunks/{chunk_id}", a.handleGet)
	rt.Handle(http.MethodDelete, "/internal/chunks/{chunk_id}", a.handleDelete)
	rt.Handle(http.MethodPost, "/internal/objects/{object_id}/tombstone", a.handleTombstone)
	rt.Handle(http.MethodGet, "/internal/workers/{worker_id}/chunks", a.handleInventory)
	rt.Handle(http.MethodGet, "/internal/workers/{worker_id}/logs", a.handleLogs)
	return rt
}

func (a *App) handleLive(w http.ResponseWriter, r *http.Request, _ common.Params) {
	common.WriteJSON(w, http.StatusOK, map[string]string{"status": "live"})
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request, _ common.Params) {
	if a.membership == nil || !a.membership.Ready() {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusServiceUnavailable, "worker_not_ready", "Waiting for worker registration and reconciliation",
		))
		return
	}
	common.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *App) handlePut(w http.ResponseWriter, r *http.Request, p common.Params) {
	chunkID, err := common.ParseUUIDParam(p["chunk_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if common.MediaType(r) != binaryMediaType {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusBadRequest, "invalid_request", "Chunk PUT requires application/octet-stream",
		))
		return
	}
	headers, err := parsePutHeaders(r)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if headers.LengthBytes > a.cfg.ChunkSizeBytes {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusBadRequest, "invalid_chunk_length", "Declared length exceeds the chunk limit",
		))
		return
	}
	body, err := common.ReadBody(r, headers.LengthBytes)
	if err != nil {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusBadRequest, "invalid_chunk_length", "Chunk body exceeds its declared length",
		))
		return
	}
	receipt, err := a.store.Put(chunkID, headers, body)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, receipt)
}

func (a *App) handleGet(w http.ResponseWriter, r *http.Request, p common.Params) {
	chunkID, err := common.ParseUUIDParam(p["chunk_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	headers, err := parseReadHeaders(r)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	data, err := a.store.Get(chunkID, headers)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", binaryMediaType)
	for k, v := range headers.ToHeaders() {
		w.Header().Set(k, v)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (a *App) handleDelete(w http.ResponseWriter, r *http.Request, p common.Params) {
	chunkID, err := common.ParseUUIDParam(p["chunk_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	headers, err := parseMutationHeaders(r)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	if err := a.store.Delete(chunkID, headers); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *App) handleTombstone(w http.ResponseWriter, r *http.Request, p common.Params) {
	objectID, err := common.ParseUUIDParam(p["object_id"])
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	var req common.TombstoneRequest
	if err := common.DecodeBody(r, &req); err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	receipt, err := a.store.Tombstone(objectID, req)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, receipt)
}

func (a *App) handleInventory(w http.ResponseWriter, r *http.Request, p common.Params) {
	workerID := p["worker_id"]
	if workerID != a.store.Identity().WorkerID {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusNotFound, "worker_not_found", "This worker has a different ID",
		))
		return
	}
	inv, err := a.store.Inventory()
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, inv)
}

func (a *App) handleLogs(w http.ResponseWriter, r *http.Request, p common.Params) {
	workerID := p["worker_id"]
	if workerID != a.store.Identity().WorkerID {
		common.WriteAPIError(w, r, common.NewAPIError(
			http.StatusNotFound, "worker_not_found", "This worker has a different ID",
		))
		return
	}
	q := r.URL.Query()
	limit, err := common.ParseLimitParam(q)
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	logs, err := a.store.QueryLogs(common.LogFilter{
		Limit:     limit,
		Level:     q.Get("level"),
		EventType: q.Get("event_type"),
		ObjectID:  q.Get("object_id"),
		ChunkID:   q.Get("chunk_id"),
		Component: q.Get("component"),
	})
	if err != nil {
		common.WriteAPIError(w, r, err)
		return
	}
	common.WriteJSON(w, http.StatusOK, map[string]any{
		"worker_id": workerID,
		"count":     len(logs),
		"logs":      logs,
	})
}
