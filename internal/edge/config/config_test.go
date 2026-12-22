package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "agent.yaml")

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	return path
}

func TestLoadDefaults(t *testing.T) {
	path := writeConfig(t, `
server_address: "127.0.0.1:9090"
authorization_token: "test-token"
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.UploadWorkers != 4 {
		t.Errorf("UploadWorkers = %d, want 4", cfg.UploadWorkers)
	}

	if cfg.ChunkBytes != 1<<20 {
		t.Errorf("ChunkBytes = %d, want %d", cfg.ChunkBytes, 1<<20)
	}

	if cfg.RPCTimeout != 30*time.Second {
		t.Errorf("RPCTimeout = %v, want 30s", cfg.RPCTimeout)
	}

	if cfg.HeartbeatInterval != 30*time.Second {
		t.Errorf("HeartbeatInterval = %v, want 30s", cfg.HeartbeatInterval)
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	expectedDB := filepath.Join(filepath.Dir(executable), "agent.db")

	if cfg.StateDB != expectedDB {
		t.Errorf("StateDB = %q, want %q", cfg.StateDB, expectedDB)
	}
}

func TestLoadCustomValues(t *testing.T) {
	path := writeConfig(t, `
server_address: "localhost:9090"
authorization_token: "custom-token"
state_db: "/tmp/magnetar/agent.db"
upload_workers: 8
chunk_bytes: 4096
rpc_timeout: "45s"
heartbeat_interval: "15s"
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.ServerAddress != "localhost:9090" {
		t.Errorf("ServerAddress = %q", cfg.ServerAddress)
	}

	if cfg.AuthorizationToken != "custom-token" {
		t.Errorf("AuthorizationToken = %q", cfg.AuthorizationToken)
	}

	if cfg.StateDB != "/tmp/magnetar/agent.db" {
		t.Errorf("StateDB = %q", cfg.StateDB)
	}

	if cfg.UploadWorkers != 8 {
		t.Errorf("UploadWorkers = %d, want 8", cfg.UploadWorkers)
	}

	if cfg.ChunkBytes != 4096 {
		t.Errorf("ChunkBytes = %d, want 4096", cfg.ChunkBytes)
	}

	if cfg.RPCTimeout != 45*time.Second {
		t.Errorf("RPCTimeout = %v, want 45s", cfg.RPCTimeout)
	}

	if cfg.HeartbeatInterval != 15*time.Second {
		t.Errorf("HeartbeatInterval = %v, want 15s", cfg.HeartbeatInterval)
	}
}

func TestLoadRelativeStateDB(t *testing.T) {
	path := writeConfig(t, `
server_address: "localhost:9090"
authorization_token: "test-token"
state_db: "data/agent.db"
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	expected := filepath.Join(filepath.Dir(path), "data", "agent.db")

	if cfg.StateDB != expected {
		t.Errorf("StateDB = %q, want %q", cfg.StateDB, expected)
	}
}

func TestLoadMissingRequiredFields(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{
			name: "missing server address",
			content: `
authorization_token: "test-token"
`,
		},
		{
			name: "missing authorization token",
			content: `
server_address: "localhost:9090"
`,
		},
		{
			name:    "empty configuration",
			content: `{}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, tt.content)

			_, err := Load(path)
			if err == nil {
				t.Fatal("Load() expected error, got nil")
			}
		})
	}
}

func TestLoadInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{
			name: "invalid server address",
			content: `
server_address: "invalid-address"
authorization_token: "token"
`,
		},
		{
			name: "invalid port",
			content: `
server_address: "localhost:99999"
authorization_token: "token"
`,
		},
		{
			name: "empty token",
			content: `
server_address: "localhost:9090"
authorization_token: " "
`,
		},
		{
			name: "zero workers",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
upload_workers: 0
`,
		},
		{
			name: "negative workers",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
upload_workers: -1
`,
		},
		{
			name: "zero chunk size",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
chunk_bytes: 0
`,
		},
		{
			name: "invalid rpc timeout",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
rpc_timeout: "invalid"
`,
		},
		{
			name: "zero heartbeat interval",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
heartbeat_interval: "0s"
`,
		},
		{
			name: "negative heartbeat interval",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
heartbeat_interval: "-10s"
`,
		},
		{
			name: "unknown field",
			content: `
server_address: "localhost:9090"
authorization_token: "token"
unknown_setting: true
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, tt.content)

			_, err := Load(path)
			if err == nil {
				t.Fatal("Load() expected error, got nil")
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.yaml"))

	if err == nil {
		t.Fatal("Load() expected error for missing file")
	}
}

func TestLoadMultipleYAMLDocuments(t *testing.T) {
	path := writeConfig(t, `
server_address: "localhost:9090"
authorization_token: "token"
---
server_address: "localhost:9091"
`)

	_, err := Load(path)
	if err == nil {
		t.Fatal("Load() expected error for multiple YAML documents")
	}
}

func TestValidate(t *testing.T) {
	cfg := &Config{
		ServerAddress:      "localhost:9090",
		AuthorizationToken: "token",
		StateDB:            "/tmp/agent.db",
		UploadWorkers:      4,
		ChunkBytes:         4096,
		RPCTimeout:         30 * time.Second,
		HeartbeatInterval:  30 * time.Second,
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
}

func TestLoadMalformedYAML(t *testing.T) {
	path := writeConfig(t, `
server_address: [invalid
`)

	_, err := Load(path)
	if err == nil {
		t.Fatal("Load() expected YAML parsing error")
	}

	if !strings.Contains(err.Error(), "decode config") {
		t.Errorf("unexpected error: %v", err)
	}
}
