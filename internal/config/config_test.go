package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validTestConfig() Config {
	cfg := DefaultConfig()

	cfg.Database.DSN = "postgres://localhost:5432/magnetar"
	cfg.Storage.Bucket = "magnetar-test"
	cfg.Storage.Region = "us-east-1"

	return cfg
}

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.GRPC.Address != "127.0.0.1:9090" {
		t.Errorf("unexpected gRPC address: %s", cfg.GRPC.Address)
	}

	if cfg.HTTP.Address != "127.0.0.1:8080" {
		t.Errorf("unexpected HTTP address: %s", cfg.HTTP.Address)
	}

	if cfg.Staging.Directory != filepath.Join(os.TempDir(), "magnetar") {
		t.Errorf("unexpected staging directory: %s", cfg.Staging.Directory)
	}


	if cfg.Ingestion.MaxConcurrentUploads != 10 ||
		cfg.Ingestion.MaxConcurrentPerAgent != 10 ||
		cfg.Ingestion.MaxConcurrentStaging != 10 {
		t.Error("unexpected upload concurrency defaults")
	}

	if cfg.Ingestion.OperationTimeout.Value() != 10*time.Second {
		t.Error("unexpected ingestion operation timeout")
	}

	if cfg.Ingestion.UploadSessionTTL.Value() != 10*time.Second {
		t.Error("unexpected upload session TTL")
	}

	if cfg.Ingestion.MaxConcurrentFinalizations <= 0 {
		t.Error("finalization workers should be positive")
	}

	if cfg.Ingestion.PromotionBatchSize != 100 ||
		cfg.Ingestion.PromotionScanInterval.Value() != 5*time.Second ||
		cfg.Ingestion.PromotionRetryInterval.Value() != 250*time.Millisecond {
		t.Error("unexpected promotion scheduler defaults")
	}

	if cfg.Ingestion.MaxChunkBytes <= 0 || cfg.Ingestion.MaxStagingBytes <= 0 {
		t.Error("upload chunk and staging limits should be positive")
	}

	if cfg.Background.RecoveryInterval.Value() != 30*time.Second {
		t.Error("unexpected recovery interval")
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr string
	}{
		{
			name:   "valid configuration",
			modify: func(c *Config) {},
		},
		{
			name: "invalid grpc address",
			modify: func(c *Config) {
				c.GRPC.Address = "invalid-address"
			},
			wantErr: "grpc.address",
		},
		{
			name: "invalid enabled http address",
			modify: func(c *Config) {
				c.HTTP.Address = ""
			},
			wantErr: "http.address",
		},
		{
			name: "missing database dsn",
			modify: func(c *Config) {
				c.Database.DSN = ""
			},
			wantErr: "database.dsn",
		},
		{
			name: "sqlite driver allowed",
			modify: func(c *Config) {
				c.Database.Driver = "sqlite"
				c.Database.DSN = ":memory:"
			},
		},
		{
			name: "unsupported database driver",
			modify: func(c *Config) {
				c.Database.Driver = "mysql"
			},
			wantErr: "database.driver",
		},
		{
			name: "missing storage bucket",
			modify: func(c *Config) {
				c.Storage.Bucket = ""
			},
			wantErr: "storage.bucket",
		},
		{
			name: "missing storage region",
			modify: func(c *Config) {
				c.Storage.Region = ""
			},
			wantErr: "storage.region",
		},
		{
			name: "missing staging directory",
			modify: func(c *Config) {
				c.Staging.Directory = " "
			},
			wantErr: "staging.directory",
		},
		{
			name: "incomplete storage credentials",
			modify: func(c *Config) {
				c.Storage.AccessKeyID = "access-key"
			},
			wantErr: "must be provided together",
		},
		{
			name: "invalid finalization concurrency",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentFinalizations = 0
			},
			wantErr: "max_concurrent_finalizations",
		},
		{
			name: "multiple finalization workers are allowed",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentFinalizations = 4
			},
		},

		{
			name: "invalid promotion workers",
			modify: func(c *Config) {
				c.Ingestion.PromotionWorkers = 0
			},
			wantErr: "promotion_workers",
		},
		{
			name: "invalid promotion queue",
			modify: func(c *Config) {
				c.Ingestion.PromotionQueueSize = 0
			},
			wantErr: "promotion_queue_size",
		},
		{
			name: "invalid promotion batch size",
			modify: func(c *Config) {
				c.Ingestion.PromotionBatchSize = 0
			},
			wantErr: "promotion_batch_size",
		},
		{
			name: "invalid promotion scan interval",
			modify: func(c *Config) {
				c.Ingestion.PromotionScanInterval = 0
			},
			wantErr: "promotion_scan_interval",
		},
		{
			name: "invalid promotion retry interval",
			modify: func(c *Config) {
				c.Ingestion.PromotionRetryInterval = 0
			},
			wantErr: "promotion_retry_interval",
		},
		{
			name: "invalid concurrent uploads",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentUploads = 0
			},
			wantErr: "max_concurrent_uploads",
		},
		{
			name: "invalid per-agent concurrency",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentPerAgent = 0
			},
			wantErr: "max_concurrent_per_agent",
		},
		{
			name: "invalid staging concurrency",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentStaging = 0
			},
			wantErr: "max_concurrent_staging",
		},
		{
			name: "invalid operation timeout",
			modify: func(c *Config) {
				c.Ingestion.OperationTimeout = 0
			},
			wantErr: "operation_timeout",
		},
		{
			name: "invalid upload session ttl",
			modify: func(c *Config) {
				c.Ingestion.UploadSessionTTL = 0
			},
			wantErr: "upload_session_ttl",
		},
		{
			name: "invalid maximum chunk size",
			modify: func(c *Config) {
				c.Ingestion.MaxChunkBytes = 0
			},
			wantErr: "max_chunk_bytes",
		},
		{
			name: "invalid staging quota",
			modify: func(c *Config) {
				c.Ingestion.MaxStagingBytes = 0
			},
			wantErr: "max_staging_bytes",
		},
		{
			name: "invalid recovery interval",
			modify: func(c *Config) {
				c.Background.RecoveryInterval = 0
			},
			wantErr: "recovery_interval",
		},
		{
			name: "invalid cleanup interval",
			modify: func(c *Config) {
				c.Background.CleanupInterval = 0
			},
			wantErr: "cleanup_interval",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			tt.modify(&cfg)

			err := cfg.Validate()

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatal("expected validation error")
			}

			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf(
					"expected error containing %q, got %q",
					tt.wantErr,
					err.Error(),
				)
			}
		})
	}
}

func TestLoadConfig(t *testing.T) {
	content := `
grpc:
  address: "127.0.0.1:9091"

http:
  address: "127.0.0.1:8081"

database:
  dsn: "postgres://localhost:5432/magnetar"

storage:
  bucket: "magnetar-test"
  region: "us-east-1"

staging:
  directory: "/custom/magnetar-staging"

background:
  recovery_interval: "45s"
  cleanup_interval: "10m"

ingestion:
  max_concurrent_uploads: 12
  max_concurrent_per_agent: 6
  max_concurrent_staging: 3
  operation_timeout: "15s"
  upload_session_ttl: "20m"
  max_chunk_bytes: 8192
  max_staging_bytes: 1048576
  promotion_batch_size: 25
  promotion_scan_interval: "12s"
  promotion_retry_interval: "500ms"
`

	path := filepath.Join(t.TempDir(), "config.yaml")

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.GRPC.Address != "127.0.0.1:9091" {
		t.Errorf("unexpected grpc address: %s", cfg.GRPC.Address)
	}

	if cfg.HTTP.Address != "127.0.0.1:8081" {
		t.Errorf("unexpected http address: %s", cfg.HTTP.Address)
	}


	if cfg.Staging.Directory != "/custom/magnetar-staging" {
		t.Errorf("staging directory = %q, want %q", cfg.Staging.Directory, "/custom/magnetar-staging")
	}

	if cfg.Ingestion.PromotionWorkers != 3 {
		t.Errorf(
			"expected default promotion workers 3, got %d",
			cfg.Ingestion.PromotionWorkers,
		)
	}

	if cfg.Ingestion.PromotionBatchSize != 25 ||
		cfg.Ingestion.PromotionScanInterval.Value() != 12*time.Second ||
		cfg.Ingestion.PromotionRetryInterval.Value() != 500*time.Millisecond {
		t.Error("promotion scheduler settings were not parsed correctly")
	}

	if cfg.Ingestion.MaxConcurrentUploads != 12 ||
		cfg.Ingestion.MaxConcurrentPerAgent != 6 ||
		cfg.Ingestion.MaxConcurrentStaging != 3 {
		t.Error("ingestion concurrency values were not parsed correctly")
	}
	if cfg.Ingestion.OperationTimeout.Value() != 15*time.Second {
		t.Error("ingestion operation timeout was not parsed correctly")
	}
	if cfg.Ingestion.UploadSessionTTL.Value() != 20*time.Minute {
		t.Error("upload session TTL was not parsed correctly")
	}
	if cfg.Ingestion.MaxChunkBytes != 8192 || cfg.Ingestion.MaxStagingBytes != 1048576 {
		t.Error("ingestion byte limits were not parsed correctly")
	}

	if cfg.Background.RecoveryInterval.Value() != 45*time.Second {
		t.Error("recovery interval was not parsed correctly")
	}

	if cfg.Background.CleanupInterval.Value() != 10*time.Minute {
		t.Error("cleanup interval was not parsed correctly")
	}
}

func TestLoadConfigRejectsUnknownFields(t *testing.T) {
	content := `
grpc:
  address: "127.0.0.1:9090"
  adress: "127.0.0.1:9091"
database:
  dsn: "postgres://localhost/magnetar"
storage:
  bucket: "magnetar-test"
  region: "us-east-1"
`

	path := filepath.Join(t.TempDir(), "config.yaml")

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("expected unknown YAML field to be rejected")
	}
}

func TestLoadConfigRejectsMultipleDocuments(t *testing.T) {
	content := `
grpc:
  address: "127.0.0.1:9090"
database:
  dsn: "postgres://localhost/magnetar"
storage:
  bucket: "magnetar-test"
  region: "us-east-1"
---
other: document
`

	path := filepath.Join(t.TempDir(), "config.yaml")

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("expected multiple YAML documents to be rejected")
	}
}
