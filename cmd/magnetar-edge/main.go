package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	// "github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/edge"
	"github.com/ashrixlabs/magnetar/internal/edge/config"
	// "github.com/ashrixlabs/magnetar/internal/edge/heartbeat"
	// "github.com/ashrixlabs/magnetar/internal/edge/runtimeconfig"
	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"github.com/ashrixlabs/magnetar/internal/edge/transport"
	"github.com/ashrixlabs/magnetar/internal/logger"
)

func main() {
	if err := run(); err != nil {
		slog.Error("agent terminated", "error", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String(
		"config",
		"configs/edge.yaml",
		"path to edge configuration",
	)
	flag.Parse()

	// --------------------------------------------------
	// 1. Initialize logger
	// --------------------------------------------------

	if err := logger.Init("INFO"); err != nil {
		return fmt.Errorf("logger error: %w", err)
	}
	logger := logger.App

	logger.Info("starting magnetar edge agent")

	// --------------------------------------------------
	// 2. Load configuration
	// --------------------------------------------------

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load agent configuration: %w", err)
	}

	logger.Info(
		"configuration loaded",
		"server", cfg.ServerAddress,
		"workers", cfg.UploadWorkers,
		"chunk_bytes", cfg.ChunkBytes,
		"heartbeat_interval", cfg.HeartbeatInterval,
		"state_db", cfg.StateDB,
	)

	// --------------------------------------------------
	// 3. Setup lifecycle context
	// --------------------------------------------------

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// --------------------------------------------------
	// 4. Open SQLite state database
	// --------------------------------------------------

	if err := os.MkdirAll(filepath.Dir(cfg.StateDB), 0700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}

	store, err := state.OpenStore(ctx, logger, state.SQLiteConfig{
		DSN:         cfg.StateDB,
		PingTimeout: 10 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("initialize state store: %w", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error("close state database", "error", err)
		}
	}()

	logger.Info("state database opened")

	// --------------------------------------------------
	// 5. Load cached agent configuration
	// --------------------------------------------------

	// runtimeConfig, err := runtimeconfig.NewRuntimeConfig(ctx, store)
	// if err != nil {
	// 	return fmt.Errorf("initialize runtime configuration: %w", err)
	// }


	// logger.Info(
	// 	"cached configuration loaded",
	// 	"revision", runtimeConfig.Revision(),
	// 	"total_sources", len(runtimeConfig.ListSources()),
	// 	"enabled_sources", runtimeConfig.EnabledSourcesCount(),
	// )

	// if runtimeConfig.Revision() == 0 {
	// 	logger.Info("agent has no cached server configuration; bootstrap required")
	// }

	// 6. Initialize runtime configuration manager.
	

	// --------------------------------------------------
	// 7. GRPC Transport Client initialization
	// --------------------------------------------------
	transport, err := transport.NewGRPCClient(transport.DialConfig{
		Address:   cfg.ServerAddress,
		Token:     cfg.AuthorizationToken,
		Plaintext: cfg.ServerPlaintext,
	})
	if err != nil {
		return fmt.Errorf("initialize server transport: %w", err)
	}
	defer func() {
		if err := transport.Close(); err != nil {
			logger.Error("close transport", "error", err)
		}
	}()


	// --------------------------------------------------
	// 8. Initialize heartbeat component
	// --------------------------------------------------
	// _, err = heartbeat.New(
	// 	transport,
	// 	store,
	// 	heartbeat.Config{
	// 		Interval:       cfg.HeartbeatInterval,
	// 		RPCTimeout:     cfg.RPCTimeout,
	// 		InitialBackoff: time.Second,
	// 		MaxBackoff:     time.Minute,
	// 	},
	// 	logger,
	// )
	// if err != nil {
	// 	return fmt.Errorf("initialize heartbeat: %w", err)
	// }

	// --------------------------------------------------
	// 8. Initialize components
	// --------------------------------------------------

	// components := agent.Components{
	// 	Transport: agent.NewPlaceholder("transport", logger),
	// 	Heartbeat: agent.NewPlaceholder("heartbeat", logger),
	// 	Scanner:   agent.NewPlaceholder("scanner", logger),
	// 	Uploader:  agent.NewPlaceholder("uploader", logger),
	// }

	// --------------------------------------------------
	// 9. Initialize agent
	// --------------------------------------------------

	app, err := edge.New(
		cfg,
		store,
		edge.Components{},
		logger,
	)
	if err != nil {
		return fmt.Errorf("initialize agent: %w", err)
	}

	logger.Info("agent initialized")

	// --------------------------------------------------
	// 10. Start application
	// --------------------------------------------------

	logger.Info("magnetar edge agent running")

	if err := app.Run(ctx); err != nil {
		return fmt.Errorf("agent runtime: %w", err)
	}

	logger.Info("magnetar edge agent stopped")

	return nil
}
