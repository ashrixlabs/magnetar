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

	if cfg.HTTP.Enabled {
		t.Error("HTTP should be disabled by default")
	}

	if cfg.Ingestion.MaxConcurrentChunks <= 0 {
		t.Error("max concurrent chunks should be positive")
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
				c.HTTP.Enabled = true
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
			name: "incomplete storage credentials",
			modify: func(c *Config) {
				c.Storage.AccessKeyID = "access-key"
			},
			wantErr: "must be provided together",
		},
		{
			name: "invalid chunk concurrency",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentChunks = 0
			},
			wantErr: "max_concurrent_chunks",
		},
		{
			name: "invalid finalization concurrency",
			modify: func(c *Config) {
				c.Ingestion.MaxConcurrentFinalizations = 0
			},
			wantErr: "max_concurrent_finalizations",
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

database:
  dsn: "postgres://localhost:5432/magnetar"

storage:
  bucket: "magnetar-test"
  region: "us-east-1"

background:
  recovery_interval: "45s"
  cleanup_interval: "10m"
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

	if cfg.HTTP.Enabled {
		t.Error("omitted HTTP enabled field should retain its default")
	}

	if cfg.Ingestion.PromotionWorkers != 3 {
		t.Errorf(
			"expected default promotion workers 3, got %d",
			cfg.Ingestion.PromotionWorkers,
		)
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
