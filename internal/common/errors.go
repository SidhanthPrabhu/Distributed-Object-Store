package common

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// APIError is an error that maps directly onto the public error envelope.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string { return e.Message }

// NewAPIError builds an APIError.
func NewAPIError(status int, code, message string) *APIError {
	return &APIError{StatusCode: status, Code: code, Message: message}
}

// AsAPIError extracts an *APIError from err.
func AsAPIError(err error) (*APIError, bool) {
	var api *APIError
	if errors.As(err, &api) {
		return api, true
	}
	return nil, false
}

type requestIDKey struct{}

// RequestID returns the correlation ID stored by the middleware.
func RequestID(ctx context.Context) uuid.UUID {
	if id, ok := ctx.Value(requestIDKey{}).(uuid.UUID); ok {
		return id
	}
	return uuid.New()
}

// WriteJSON writes a JSON response with the given status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	body, err := CompactJSON(v)
	if err != nil {
		log.Printf("response encoding failed: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// WriteError writes the standard error envelope.
func WriteError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	id := RequestID(r.Context())
	w.Header().Set("X-Request-ID", id.String())
	WriteJSON(w, status, ErrorEnvelope{Error: ErrorDetail{Code: code, Message: message, RequestID: id}})
}

// WriteAPIError writes err as an envelope; unknown errors become sanitized 500s.
func WriteAPIError(w http.ResponseWriter, r *http.Request, err error) {
	if api, ok := AsAPIError(err); ok {
		WriteError(w, r, api.StatusCode, api.Code, api.Message)
		return
	}
	log.Printf("Request failed: %s: %v", RequestID(r.Context()), err)
	WriteError(w, r, http.StatusInternalServerError, "internal_error", "Unexpected internal error")
}

// InvalidRequest is the normalized 400 used for validation failures.
func InvalidRequest() *APIError {
	return NewAPIError(http.StatusBadRequest, "invalid_request", "Request validation failed")
}

// ReadBounded reads at most limit bytes from r and fails if more data follows.
func ReadBounded(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("body exceeds %d bytes", limit)
	}
	return data, nil
}

// ReadBody reads at most limit bytes and fails if the body is larger.
func ReadBody(r *http.Request, limit int64) ([]byte, error) {
	return ReadBounded(r.Body, limit)
}

// ParseLimitParam parses an optional ?limit= query parameter (default 100, clamped to 1..10000).
func ParseLimitParam(q url.Values) (int, error) {
	raw := q.Get("limit")
	if raw == "" {
		return 100, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, InvalidRequest()
	}
	return ClampLimit(n), nil
}

// NoRedirect prevents an http.Client from following HTTP redirects.
func NoRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// ServeHTTP listens on addr until ctx is cancelled, then gracefully shuts down.
func ServeHTTP(ctx context.Context, addr string, handler http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: handler}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()
	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
	}
	return <-errCh
}

// DecodeBody reads and validates a JSON body into dst (any failure is a 400).
func DecodeBody(r *http.Request, dst any) error {
	data, err := ReadBody(r, 4<<20)
	if err != nil {
		return InvalidRequest()
	}
	if err := DecodeModel(data, dst); err != nil {
		return InvalidRequest()
	}
	return nil
}

// ParseUUIDParam validates a path parameter.
func ParseUUIDParam(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.UUID{}, InvalidRequest()
	}
	return id, nil
}

// MediaType returns the lowercase media type without parameters.
func MediaType(r *http.Request) string {
	value := r.Header.Get("Content-Type")
	if i := strings.Index(value, ";"); i >= 0 {
		value = value[:i]
	}
	return strings.ToLower(strings.TrimSpace(value))
}

// Params holds path parameters extracted by the router.
type Params map[string]string

// HandlerFunc handles a routed request.
type HandlerFunc func(w http.ResponseWriter, r *http.Request, p Params)

type route struct {
	method   string
	segments []string
	handler  HandlerFunc
}

// Router is a small method+path router that answers misses with the JSON envelope.
type Router struct{ routes []route }

// Handle registers pattern (for example /api/v1/objects/{object_id}) for method.
func (rt *Router) Handle(method, pattern string, h HandlerFunc) {
	rt.routes = append(rt.routes, route{method: method, segments: splitPath(pattern), handler: h})
}

func splitPath(p string) []string {
	return strings.Split(strings.Trim(p, "/"), "/")
}

func (route route) match(segments []string) (Params, bool) {
	if len(segments) != len(route.segments) {
		return nil, false
	}
	params := Params{}
	for i, seg := range route.segments {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			if segments[i] == "" {
				return nil, false
			}
			params[seg[1:len(seg)-1]] = segments[i]
		} else if seg != segments[i] {
			return nil, false
		}
	}
	return params, true
}

func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	segments := splitPath(r.URL.Path)
	var allowed []string
	for _, candidate := range rt.routes {
		params, ok := candidate.match(segments)
		if !ok {
			continue
		}
		if candidate.method == r.Method {
			candidate.handler(w, r, params)
			return
		}
		allowed = append(allowed, candidate.method)
	}
	if len(allowed) > 0 {
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		WriteError(w, r, http.StatusMethodNotAllowed, "http_error", "Method Not Allowed")
		return
	}
	WriteError(w, r, http.StatusNotFound, "not_found", "Not Found")
}

// WithRequestID correlates requests, echoes X-Request-ID, and converts panics into sanitized 500s.
func WithRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.Header.Get("X-Request-ID"))
		if err != nil {
			id = uuid.New()
		}
		r = r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id))
		w.Header().Set("X-Request-ID", id.String())
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				log.Printf("Request failed: %s: %v\n%s", id, rec, debug.Stack())
				WriteError(w, r, http.StatusInternalServerError, "internal_error", "Unexpected internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
