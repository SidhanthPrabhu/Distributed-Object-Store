// Package worker implements the durable chunk storage worker node.
package worker

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"course-distributed-object-store/internal/common"
)

// WorkerConfig holds startup settings for a storage worker.
type WorkerConfig struct {
	common.StorageConfig
	WorkerID            string
	DataDir             string
	ControllerURL       string
	ScanIntervalSeconds float64
}

// DefaultWorkerConfig returns the default settings for workerID storing data at dataDir.
func DefaultWorkerConfig(workerID, dataDir string) WorkerConfig {
	return WorkerConfig{
		StorageConfig:       common.DefaultStorageConfig(),
		WorkerID:            workerID,
		DataDir:             dataDir,
		ScanIntervalSeconds: 1.0,
	}
}

// WorkerConfigFromEnv loads OBJECT_STORE_* worker configuration and validates it.
func WorkerConfigFromEnv() (WorkerConfig, error) {
	workerID := "worker1"
	if v, ok := os.LookupEnv("OBJECT_STORE_WORKER_ID"); ok {
		workerID = v
	}
	dataDir := filepath.Join(".local-data", workerID)
	if v, ok := os.LookupEnv("OBJECT_STORE_WORKER_DATA_DIR"); ok {
		dataDir = v
	}
	cfg := DefaultWorkerConfig(workerID, dataDir)
	if v, ok := os.LookupEnv("OBJECT_STORE_CHUNK_SIZE_BYTES"); ok {
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return cfg, fmt.Errorf("OBJECT_STORE_CHUNK_SIZE_BYTES: %w", err)
		}
		cfg.ChunkSizeBytes = n
	}
	if v, ok := os.LookupEnv("OBJECT_STORE_CONTROLLER_URL"); ok {
		if v == "" {
			return cfg, errors.New("OBJECT_STORE_CONTROLLER_URL must not be empty when set")
		}
		cfg.ControllerURL = v
	}
	if v, ok := os.LookupEnv("OBJECT_STORE_SCAN_INTERVAL_SECONDS"); ok {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return cfg, fmt.Errorf("OBJECT_STORE_SCAN_INTERVAL_SECONDS: %w", err)
		}
		cfg.ScanIntervalSeconds = f
	}
	return cfg, cfg.Validate()
}

// Validate checks every worker setting and normalizes ControllerURL if non-empty.
func (c *WorkerConfig) Validate() error {
	if err := c.StorageConfig.Validate(); err != nil {
		return err
	}
	if !common.IsValidWorkerID(c.WorkerID) {
		return fmt.Errorf("invalid worker_id %q", c.WorkerID)
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return errors.New("data_dir must not be empty")
	}
	if math.IsNaN(c.ScanIntervalSeconds) || math.IsInf(c.ScanIntervalSeconds, 0) || !(c.ScanIntervalSeconds > 0) {
		return errors.New("scan_interval_seconds must be a finite positive number")
	}
	if c.ControllerURL != "" {
		origin, err := common.NormalizeOrigin(c.ControllerURL)
		if err != nil {
			return errors.New("Controller URL must be an HTTP(S) origin without credentials")
		}
		c.ControllerURL = origin
	}
	return nil
}
