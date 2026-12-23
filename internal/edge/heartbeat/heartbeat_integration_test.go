package heartbeat

import (
	"context"
	"log/slog"
	// "os"
	"path/filepath"
	"testing"
	"time"

	// "github.com/ashrixlabs/magnetar/internal/edge"
	// "github.com/ashrixlabs/magnetar/internal/edge/heartbeat"
	"github.com/ashrixlabs/magnetar/internal/edge/runtimeconfig"
	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"github.com/ashrixlabs/magnetar/internal/edge/transport"
)

type integrationManagementClient struct {
	reply         transport.HeartbeatReply
	configuration state.AgentConfiguration
}

func (c *integrationManagementClient) Heartbeat(
	ctx context.Context,
	revision int64,
) (transport.HeartbeatReply, error) {
	return c.reply, nil
}

func (c *integrationManagementClient) GetConfiguration(
	ctx context.Context,
	revision int64,
) (state.AgentConfiguration, error) {
	return c.configuration, nil
}

func TestHeartbeat_SyncsAndPersistsConfiguration(t *testing.T) {
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "edge.db")

	openStore := func() *state.Store {
		t.Helper()

		store, err := state.OpenStore(ctx, slog.Default(), state.SQLiteConfig{
			DSN:         dbPath,
			PingTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("open state store: %v", err)
		}

		return store
	}

	// Initial local state.
	store := openStore()

	initialConfig := state.AgentConfiguration{
		Revision: 1,
		Sources: []state.Source{
			{
				ID:           "source-1",
				RootPath:     "/data/documents",
				ScanInterval: 300,
				MaxFileSize:  1024 * 1024 * 100,
				Enabled:      true,
			},
		},
	}

	if err := store.ApplyConfiguration(ctx, initialConfig); err != nil {
		t.Fatalf("apply initial configuration: %v", err)
	}

	runtime, err := runtimeconfig.NewRuntimeConfig(ctx, store)
	if err != nil {
		t.Fatalf("create runtime config: %v", err)
	}

	// Simulate the server having a newer configuration.
	serverConfig := state.AgentConfiguration{
		Revision: 2,
		Sources: []state.Source{
			{
				ID:           "source-1",
				RootPath:     "/data/documents",
				ScanInterval: 120,
				MaxFileSize:  1024 * 1024 * 200,
				Enabled:      true,
			},
			{
				ID:           "source-2",
				RootPath:     "/data/images",
				ScanInterval: 600,
				MaxFileSize:  1024 * 1024 * 500,
				Enabled:      true,
			},
		},
	}

	client := &integrationManagementClient{
		reply: transport.HeartbeatReply{
			LatestConfigRevision: 2,
		},
		configuration: serverConfig,
	}

	hb, err := New(
		client,
		runtime,
		Config{
			Interval:       time.Minute,
			RPCTimeout:     5 * time.Second,
			InitialBackoff: time.Second,
			MaxBackoff:     30 * time.Second,
		},
		slog.Default(),
	)
	if err != nil {
		t.Fatalf("create heartbeat: %v", err)
	}

	// Trigger one heartbeat synchronization.
	if err := hb.send(ctx); err != nil {
		t.Fatalf("heartbeat synchronization: %v", err)
	}

	// Verify the in-memory runtime configuration.
	current, err := runtime.Current(ctx)
	if err != nil {
		t.Fatalf("read runtime configuration: %v", err)
	}

	if current.Revision != 2 {
		t.Fatalf("runtime revision = %d, want 2", current.Revision)
	}

	if len(current.Sources) != 2 {
		t.Fatalf("runtime source count = %d, want 2", len(current.Sources))
	}

	// Close and reopen SQLite to simulate an edge process restart.
	if err := store.Close(); err != nil {
		t.Fatalf("close state store: %v", err)
	}

	store = openStore()
	defer store.Close()

	// Reconstruct runtime configuration from persisted state.
	restartedRuntime, err := runtimeconfig.NewRuntimeConfig(ctx, store)
	if err != nil {
		t.Fatalf("recreate runtime config: %v", err)
	}

	restartedConfig, err := restartedRuntime.Current(ctx)
	if err != nil {
		t.Fatalf("read restarted runtime configuration: %v", err)
	}

	if restartedConfig.Revision != 2 {
		t.Fatalf(
			"persisted revision = %d, want 2",
			restartedConfig.Revision,
		)
	}

	if len(restartedConfig.Sources) != 2 {
		t.Fatalf(
			"persisted source count = %d, want 2",
			len(restartedConfig.Sources),
		)
	}

	if restartedConfig.Sources[0].ID == "" {
		t.Fatal("persisted source has empty ID")
	}
}