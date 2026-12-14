package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// StorageConfig holds the settings shared by the controller and workers.
type StorageConfig struct {
	ChunkSizeBytes    int64
	ReplicationFactor int
}

// DefaultStorageConfig returns the course defaults (1 MB chunks, two copies).
func DefaultStorageConfig() StorageConfig {
	return StorageConfig{ChunkSizeBytes: 1_000_000, ReplicationFactor: 2}
}

// Validate checks the shared storage settings.
func (c StorageConfig) Validate() error {
	if c.ChunkSizeBytes <= 0 {
		return errors.New("chunk_size_bytes must be positive")
	}
	if c.ReplicationFactor != 2 {
		return errors.New("replication_factor must be 2")
	}
	return nil
}

// ControllerConfig holds every controller setting.
type ControllerConfig struct {
	StorageConfig
	DatabasePath                  string
	WorkerAddresses               map[string]string
	HeartbeatIntervalSeconds      float64
	SuspectAfterSeconds           float64
	UnavailableAfterSeconds       float64
	HTTPTimeoutSeconds            float64
	HTTPMaxConnections            int64
	HTTPAttempts                  int64
	ReconciliationIntervalSeconds float64
	InventoryMaxBytes             int64
	UploadMaxBytes                int64
	DownloadTempQuotaBytes        int64
	TemporaryDirectory            string
}

// DefaultControllerConfig returns the documented defaults.
func DefaultControllerConfig() ControllerConfig {
	addrs := map[string]string{}
	for _, id := range WorkerIDs {
		addrs[id] = fmt.Sprintf("http://%s:8000", id)
	}
	return ControllerConfig{
		StorageConfig:                 DefaultStorageConfig(),
		DatabasePath:                  ".local-data/controller/metadata.sqlite3",
		WorkerAddresses:               addrs,
		HeartbeatIntervalSeconds:      1.0,
		SuspectAfterSeconds:           3.0,
		UnavailableAfterSeconds:       5.0,
		HTTPTimeoutSeconds:            5.0,
		HTTPMaxConnections:            16,
		HTTPAttempts:                  2,
		ReconciliationIntervalSeconds: 1.0,
		InventoryMaxBytes:             8_000_000,
		UploadMaxBytes:                1_000_000_000,
		DownloadTempQuotaBytes:        1_000_000_000,
	}
}

func finitePositive(name string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || !(v > 0) {
		return fmt.Errorf("%s must be a finite positive number", name)
	}
	return nil
}

// NormalizeOrigin validates an HTTP(S) origin and returns scheme://host:port.
func NormalizeOrigin(address string) (string, error) {
	bad := errors.New("Worker addresses must be HTTP(S) origins without credentials")
	u, err := url.Parse(address)
	if err != nil {
		return "", bad
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") ||
		u.Opaque != "" {
		return "", bad
	}
	port := 0
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 || n > 65535 {
			return "", bad
		}
		port = n
	}
	if port == 0 {
		port = 443
		if u.Scheme == "http" {
			port = 80
		}
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("%s://%s:%d", u.Scheme, host, port), nil
}

// Validate checks every setting and normalizes worker addresses in place.
func (c *ControllerConfig) Validate() error {
	if err := c.StorageConfig.Validate(); err != nil {
		return err
	}
	if len(c.WorkerAddresses) != len(WorkerIDs) {
		return errors.New("Configure exactly worker1 through worker4")
	}
	normalized := map[string]string{}
	distinct := map[string]bool{}
	for _, id := range WorkerIDs {
		address, ok := c.WorkerAddresses[id]
		if !ok {
			return errors.New("Configure exactly worker1 through worker4")
		}
		origin, err := NormalizeOrigin(address)
		if err != nil {
			return err
		}
		normalized[id] = origin
		distinct[origin] = true
	}
	if len(distinct) != len(WorkerIDs) {
		return errors.New("Each worker must have a distinct configured address")
	}
	c.WorkerAddresses = normalized
	for name, v := range map[string]float64{
		"heartbeat_interval_seconds":      c.HeartbeatIntervalSeconds,
		"suspect_after_seconds":           c.SuspectAfterSeconds,
		"unavailable_after_seconds":       c.UnavailableAfterSeconds,
		"http_timeout_seconds":            c.HTTPTimeoutSeconds,
		"reconciliation_interval_seconds": c.ReconciliationIntervalSeconds,
	} {
		if err := finitePositive(name, v); err != nil {
			return err
		}
	}
	for name, v := range map[string]int64{
		"http_max_connections":      c.HTTPMaxConnections,
		"inventory_max_bytes":       c.InventoryMaxBytes,
		"upload_max_bytes":          c.UploadMaxBytes,
		"download_temp_quota_bytes": c.DownloadTempQuotaBytes,
	} {
		if v <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if c.HTTPAttempts < 1 || c.HTTPAttempts > 3 {
		return errors.New("http_attempts must be between 1 and 3")
	}
	if !(c.HeartbeatIntervalSeconds < c.SuspectAfterSeconds && c.SuspectAfterSeconds < c.UnavailableAfterSeconds) {
		return errors.New("Require heartbeat interval < suspect timeout < unavailable timeout")
	}
	return nil
}

func envInt(name string, dst *int64) error {
	v, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*dst = n
	return nil
}

func envFloat(name string, dst *float64) error {
	v, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*dst = f
	return nil
}

// ControllerConfigFromEnv reads OBJECT_STORE_* settings and validates them.
func ControllerConfigFromEnv() (ControllerConfig, error) {
	c := DefaultControllerConfig()
	if v, ok := os.LookupEnv("OBJECT_STORE_DATABASE_PATH"); ok {
		c.DatabasePath = v
	}
	if v, ok := os.LookupEnv("OBJECT_STORE_WORKER_ADDRESSES"); ok {
		addrs := map[string]string{}
		if err := json.Unmarshal([]byte(v), &addrs); err != nil {
			return c, fmt.Errorf("OBJECT_STORE_WORKER_ADDRESSES: %w", err)
		}
		c.WorkerAddresses = addrs
	}
	if v, ok := os.LookupEnv("OBJECT_STORE_TEMPORARY_DIRECTORY"); ok {
		c.TemporaryDirectory = v
	}
	var attempts int64 = c.HTTPAttempts
	steps := []error{
		envInt("OBJECT_STORE_CHUNK_SIZE_BYTES", &c.ChunkSizeBytes),
		envFloat("OBJECT_STORE_HEARTBEAT_INTERVAL_SECONDS", &c.HeartbeatIntervalSeconds),
		envFloat("OBJECT_STORE_SUSPECT_AFTER_SECONDS", &c.SuspectAfterSeconds),
		envFloat("OBJECT_STORE_UNAVAILABLE_AFTER_SECONDS", &c.UnavailableAfterSeconds),
		envFloat("OBJECT_STORE_HTTP_TIMEOUT_SECONDS", &c.HTTPTimeoutSeconds),
		envInt("OBJECT_STORE_HTTP_MAX_CONNECTIONS", &c.HTTPMaxConnections),
		envInt("OBJECT_STORE_HTTP_ATTEMPTS", &attempts),
		envFloat("OBJECT_STORE_RECONCILIATION_INTERVAL_SECONDS", &c.ReconciliationIntervalSeconds),
		envInt("OBJECT_STORE_INVENTORY_MAX_BYTES", &c.InventoryMaxBytes),
		envInt("OBJECT_STORE_UPLOAD_MAX_BYTES", &c.UploadMaxBytes),
		envInt("OBJECT_STORE_DOWNLOAD_TEMP_QUOTA_BYTES", &c.DownloadTempQuotaBytes),
	}
	for _, err := range steps {
		if err != nil {
			return c, err
		}
	}
	c.HTTPAttempts = attempts
	return c, c.Validate()
}

// ListenAddress returns the bind address for a service (OBJECT_STORE_BIND_ADDR, default 0.0.0.0:8000).
func ListenAddress() string {
	if v := os.Getenv("OBJECT_STORE_BIND_ADDR"); v != "" {
		return v
	}
	return net.JoinHostPort("0.0.0.0", "8000")
}
