package config

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultUploadWorkers     = 4
	defaultScanWorkers       = 4
	defaultScanQueueSize     = 100
	defaultChunkBytes        = 1 << 20 // 1 MiB
	defaultRPCTimeout        = 30 * time.Second
	defaultHeartbeatInterval = 30 * time.Second
	defaultStateDBName       = "agent.db"
)

type Config struct {
	ServerAddress      string
	AuthorizationToken string
	StateDB            string

	UploadWorkers int
	ScanWorkers       int
	ScanQueueSize     int
	ChunkBytes        int


	RPCTimeout        time.Duration
	HeartbeatInterval time.Duration
	ServerPlaintext   bool
}

type yamlConfig struct {
	ServerAddress      string `yaml:"server_address"`
	AuthorizationToken string `yaml:"authorization_token"`
	StateDB            string `yaml:"state_db"`
	UploadWorkers      int    `yaml:"upload_workers"`
	ScanWorkers       int    `yaml:"scan_workers"`
	ScanQueueSize     int    `yaml:"scan_queue_size"`
	ChunkBytes         int    `yaml:"chunk_bytes"`
	RPCTimeout         string `yaml:"rpc_timeout"`
	HeartbeatInterval  string `yaml:"heartbeat_interval"`
	ServerPlaintext    bool   `yaml:"server_plaintext"`
}

// Load reads, defaults, and validates the agent configuration.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	raw := yamlConfig{
		UploadWorkers:     defaultUploadWorkers,
		ScanWorkers:       defaultScanWorkers,
		ScanQueueSize:     defaultScanQueueSize,
		ChunkBytes:        defaultChunkBytes,
		RPCTimeout:        defaultRPCTimeout.String(),
		HeartbeatInterval: defaultHeartbeatInterval.String(),
	}

	decoder := yaml.NewDecoder(strings.NewReader(string(data)))
	decoder.KnownFields(true)

	if err := decoder.Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}

	// Reject multiple YAML documents.
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("decode additional YAML document: %w", err)
		}
		return nil, errors.New("multiple YAML documents are not supported")
	}

	cfg := &Config{
		ServerAddress:      strings.TrimSpace(raw.ServerAddress),
		AuthorizationToken: raw.AuthorizationToken,
		UploadWorkers:      raw.UploadWorkers,
		ScanWorkers:        raw.ScanWorkers,
		ScanQueueSize:      raw.ScanQueueSize,
		ChunkBytes:         raw.ChunkBytes,
		ServerPlaintext:    raw.ServerPlaintext,
	}

	if raw.StateDB == "" {
		executable, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("resolve executable path: %w", err)
		}

		cfg.StateDB = filepath.Join(
			filepath.Dir(executable),
			defaultStateDBName,
		)
	} else if filepath.IsAbs(raw.StateDB) {
		cfg.StateDB = filepath.Clean(raw.StateDB)
	} else {
		cfg.StateDB = filepath.Join(filepath.Dir(path), raw.StateDB)
	}

	cfg.RPCTimeout, err = time.ParseDuration(raw.RPCTimeout)
	if err != nil {
		return nil, fmt.Errorf("parse rpc_timeout: %w", err)
	}

	cfg.HeartbeatInterval, err = time.ParseDuration(raw.HeartbeatInterval)
	if err != nil {
		return nil, fmt.Errorf("parse heartbeat_interval: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// Validate checks whether the configuration is usable.
func (c *Config) Validate() error {
	if c.ServerAddress == "" {
		return errors.New("server_address is required")
	}

	host, port, err := net.SplitHostPort(c.ServerAddress)
	if err != nil {
		return fmt.Errorf("invalid server_address: %w", err)
	}

	if host == "" {
		return errors.New("server_address host is required")
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("server_address must contain a valid port")
	}

	if strings.TrimSpace(c.AuthorizationToken) == "" {
		return errors.New("authorization_token is required")
	}

	if c.StateDB == "" {
		return errors.New("state_db is required")
	}

	if c.UploadWorkers <= 0 {
		return errors.New("upload_workers must be greater than zero")
	}

	if c.ScanWorkers <= 0 {
		return errors.New("scan_workers must be greater than zero")
	}

	if c.ScanQueueSize <= 0 {
		return errors.New("scan_queue_size must be greater than zero")
	}

	if c.ChunkBytes <= 0 {
		return errors.New("chunk_bytes must be greater than zero")
	}

	if c.RPCTimeout <= 0 {
		return errors.New("rpc_timeout must be greater than zero")
	}

	if c.HeartbeatInterval <= 0 {
		return errors.New("heartbeat_interval must be greater than zero")
	}

	return nil
}
