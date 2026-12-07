package config

import (
	"fmt"
	"io"
	"net"
	"os"
	// "os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the complete Magnetar server configuration.
type Config struct {
	GRPC       GRPCConfig       `yaml:"grpc"`
	HTTP       HTTPConfig       `yaml:"http"`
	Database   DatabaseConfig   `yaml:"database"`
	Storage    StorageConfig    `yaml:"storage"`
	Staging    StagingConfig    `yaml:"staging"`
	Ingestion  IngestionConfig  `yaml:"ingestion"`
	Agent      AgentConfig      `yaml:"agent"`
	Background BackgroundConfig `yaml:"background"`
}

type GRPCConfig struct {
	Address string `yaml:"address"`
}

type HTTPConfig struct {
	Enabled bool   `yaml:"enabled"`
	Address string `yaml:"address"`
}

type DatabaseConfig struct {
	Driver           string   `yaml:"driver"`
	DSN              string   `yaml:"dsn"`
	MaxOpenConns     int      `yaml:"max_open_conns"`
	MaxIdleConns     int      `yaml:"max_idle_conns"`
	ConnMaxLifetime  Duration `yaml:"conn_max_lifetime"`
	ConnMaxIdleTime  Duration `yaml:"conn_max_idle_time"`
	PingTimeout      Duration `yaml:"ping_timeout"`
	MigrationTimeout Duration `yaml:"migration_timeout"`
}

type StorageConfig struct {
	Endpoint             string `yaml:"endpoint"`
	Bucket               string `yaml:"bucket"`
	Region               string `yaml:"region"`
	AccessKeyID          string `yaml:"access_key_id"`
	SecretAccessKey      string `yaml:"secret_access_key"`
	UsePathStyle         bool   `yaml:"use_path_style"`
	MultipartPartSize    int64  `yaml:"multipart_part_size"`
	MultipartConcurrency int    `yaml:"multipart_concurrency"`
}

type StagingConfig struct {
	Directory string `yaml:"directory"`
}

type IngestionConfig struct {
	MaxConcurrentUploads       int      `yaml:"max_concurrent_uploads"`
	MaxConcurrentPerAgent      int      `yaml:"max_concurrent_per_agent"`
	MaxConcurrentStaging       int      `yaml:"max_concurrent_staging"`
	OperationTimeout           Duration `yaml:"operation_timeout"`
	UploadSessionTTL           Duration `yaml:"upload_session_ttl"`
	MaxChunkBytes              int      `yaml:"max_chunk_bytes"`
	MaxStagingBytes            int64    `yaml:"max_staging_bytes"`
	MaxConcurrentFinalizations int      `yaml:"max_concurrent_finalizations"`
	FinalizationQueueSize      int      `yaml:"finalization_queue_size"`
	PromotionWorkers           int      `yaml:"promotion_workers"`
	PromotionQueueSize         int      `yaml:"promotion_queue_size"`
	PromotionBatchSize         int      `yaml:"promotion_batch_size"`
	PromotionScanInterval      Duration `yaml:"promotion_scan_interval"`
	PromotionRetryInterval     Duration `yaml:"promotion_retry_interval"`
}

type AgentConfig struct {
	CredentialTTL Duration `yaml:"credential_ttl"`
}

type BackgroundConfig struct {
	RecoveryInterval Duration `yaml:"recovery_interval"`
	CleanupInterval  Duration `yaml:"cleanup_interval"`
}

// Duration allows YAML configuration to use human-readable durations,
// such as "30s", "5m", or "1h".
type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var value string

	if err := node.Decode(&value); err != nil {
		return fmt.Errorf("duration must be a string: %w", err)
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value, err)
	}

	*d = Duration(parsed)
	return nil
}

func (d Duration) Value() time.Duration {
	return time.Duration(d)
}

// DefaultConfig returns the default server configuration.
func DefaultConfig() Config {
	return Config{
		GRPC: GRPCConfig{
			Address: "127.0.0.1:9090",
		},
		HTTP: HTTPConfig{
			Enabled: false,
			Address: "127.0.0.1:8080",
		},
		Database: DatabaseConfig{
			Driver:           "postgres",
			DSN:              "",
			MaxOpenConns:     20,
			MaxIdleConns:     5,
			ConnMaxLifetime:  Duration(30 * time.Minute),
			ConnMaxIdleTime:  Duration(5 * time.Minute),
			PingTimeout:      Duration(5 * time.Second),
			MigrationTimeout: Duration(60 * time.Second),
		},
		Ingestion: IngestionConfig{
			MaxConcurrentUploads:       10,
			MaxConcurrentPerAgent:      10,
			MaxConcurrentStaging:       10,
			OperationTimeout:           Duration(10 * time.Second),
			UploadSessionTTL:           Duration(10 * time.Second),
			MaxChunkBytes:              10000,
			MaxStagingBytes:            4096,
			MaxConcurrentFinalizations: 4,
			FinalizationQueueSize:      16,
			PromotionWorkers:           3,
			PromotionQueueSize:         30,
			PromotionBatchSize:         100,
			PromotionScanInterval:      Duration(5 * time.Second),
			PromotionRetryInterval:     Duration(250 * time.Millisecond),
		},
		Storage: StorageConfig{
			Endpoint:             "",
			Bucket:               "",
			Region:               "us-east-1",
			UsePathStyle:         false,
			MultipartPartSize:    16 * 1024 * 1024,
			MultipartConcurrency: 1,
		},
		Staging: StagingConfig{
			Directory: filepath.Join(os.TempDir(), "magnetar"),
		},
		Agent: AgentConfig{
			CredentialTTL: Duration(2160 * time.Hour),
		},
		Background: BackgroundConfig{
			RecoveryInterval: Duration(30 * time.Second),
			CleanupInterval:  Duration(5 * time.Minute),
		},
	}
}

// LoadConfig loads configuration from a YAML file.
//
// Defaults are applied first, so omitted YAML fields retain their
// default values.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()

	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open configuration: %w", err)
	}
	defer func() {
		_ = file.Close()
	}()

	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)

	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}

	// Reject additional YAML documents. A configuration file should
	// contain exactly one document.
	var extra yaml.Node

	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return Config{}, fmt.Errorf(
				"configuration must contain only one YAML document",
			)
		}

		return Config{}, fmt.Errorf(
			"decode trailing configuration: %w",
			err,
		)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("validate configuration: %w", err)
	}

	return cfg, nil
}

// Validate checks whether the configuration is internally consistent.
func (c Config) Validate() error {
	if err := validateAddress("grpc.address", c.GRPC.Address); err != nil {
		return err
	}

	if c.HTTP.Enabled {
		if err := validateAddress("http.address", c.HTTP.Address); err != nil {
			return err
		}
	}

	switch strings.ToLower(strings.TrimSpace(c.Database.Driver)) {
	case "", "postgres", "sqlite":
	default:
		return fmt.Errorf("database.driver %q is unsupported (supported: postgres, sqlite)", c.Database.Driver)
	}

	if strings.TrimSpace(c.Database.DSN) == "" {
		return fmt.Errorf("database.dsn is required")
	}

	if c.Database.MaxOpenConns <= 0 {
		return fmt.Errorf("database max_open_conns must be greater than zero")
	}

	if c.Database.MaxIdleConns < 0 {
		return fmt.Errorf("database max_idle_conns cannot be negative")
	}

	if c.Database.MaxIdleConns > c.Database.MaxOpenConns {
		return fmt.Errorf("database max_idle_conns cannot exceed max_open_conns")
	}

	if c.Database.ConnMaxLifetime.Value() <= 0 {
		return fmt.Errorf("database conn_max_lifetime must be positive")
	}

	if c.Database.ConnMaxIdleTime.Value() <= 0 {
		return fmt.Errorf("database conn_max_idle_time must be positive")
	}

	if c.Database.PingTimeout.Value() <= 0 {
		return fmt.Errorf("database ping_timeout must be positive")
	}

	if c.Database.MigrationTimeout.Value() <= 0 {
		return fmt.Errorf("database migration_timeout must be positive")
	}

	if strings.TrimSpace(c.Storage.Bucket) == "" {
		return fmt.Errorf("storage.bucket is required")
	}

	if strings.TrimSpace(c.Storage.Region) == "" {
		return fmt.Errorf("storage.region is required")
	}

	if strings.TrimSpace(c.Staging.Directory) == "" {
		return fmt.Errorf("staging.directory is required")
	}

	if (c.Storage.AccessKeyID == "") !=
		(c.Storage.SecretAccessKey == "") {
		return fmt.Errorf("storage access key and secret key must be provided together")
	}

	if c.Storage.MultipartPartSize < 5*1024*1024 {
		return fmt.Errorf("storage multipart_part_size must be at least 5 MiB")
	}

	if c.Storage.MultipartConcurrency <= 0 {
		return fmt.Errorf("storage multipart_concurrency must be positive")
	}

	if c.Ingestion.MaxConcurrentFinalizations <= 0 {
		return fmt.Errorf("ingestion.max_concurrent_finalizations must be greater than zero")
	}

	if c.Ingestion.PromotionWorkers <= 0 {
		return fmt.Errorf("ingestion.promotion_workers must be greater than zero")
	}

	if c.Ingestion.PromotionQueueSize <= 0 {
		return fmt.Errorf("ingestion.promotion_queue_size must be greater than zero")
	}

	if c.Ingestion.PromotionBatchSize <= 0 {
		return fmt.Errorf("ingestion.promotion_batch_size must be greater than zero")
	}

	if c.Ingestion.PromotionScanInterval.Value() <= 0 {
		return fmt.Errorf("ingestion.promotion_scan_interval must be greater than zero")
	}

	if c.Ingestion.PromotionRetryInterval.Value() <= 0 {
		return fmt.Errorf("ingestion.promotion_retry_interval must be greater than zero")
	}

	if c.Ingestion.MaxConcurrentUploads <= 0 {
		return fmt.Errorf("ingestion.max_concurrent_uploads must be greater than zero")
	}

	if c.Ingestion.MaxConcurrentPerAgent <= 0 {
		return fmt.Errorf("ingestion.max_concurrent_per_agent must be greater than zero")
	}

	if c.Ingestion.MaxConcurrentStaging <= 0 {
		return fmt.Errorf("ingestion.max_concurrent_staging must be greater than zero")
	}

	if c.Ingestion.OperationTimeout.Value() <= 0 {
		return fmt.Errorf("ingestion.operation_timeout must be greater than zero")
	}

	if c.Ingestion.UploadSessionTTL.Value() <= 0 {
		return fmt.Errorf("ingestion.upload_session_ttl must be greater than zero")
	}

	if c.Ingestion.MaxChunkBytes <= 0 {
		return fmt.Errorf("ingestion.max_chunk_bytes must be greater than zero")
	}

	if c.Ingestion.MaxStagingBytes <= 0 {
		return fmt.Errorf("ingestion.max_staging_bytes must be greater than zero")
	}

	if c.Background.RecoveryInterval.Value() <= 0 {
		return fmt.Errorf("background.recovery_interval must be greater than zero")
	}

	if c.Background.CleanupInterval.Value() <= 0 {
		return fmt.Errorf("background.cleanup_interval must be greater than zero")
	}

	return nil
}

func validateAddress(name, address string) error {
	if strings.TrimSpace(address) == "" {
		return fmt.Errorf("%s is required", name)
	}

	if _, _, err := net.SplitHostPort(address); err != nil {
		return fmt.Errorf("%s is invalid: %w", name, err)
	}

	return nil
}
