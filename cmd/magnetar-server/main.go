package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashrixlabs/magnetar/internal/logger"
	"github.com/ashrixlabs/magnetar/internal/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error("Magnetar server exited with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String(
		"config",
		"configs/magnetar.yaml",
		"path to Magnetar server configuration",
	)
	flag.Parse()

	// Load and validate configuration.
	cfg, err := server.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

		// Initialize structured logging.
	if err := logger.Init("INFO"); err != nil {
		return fmt.Errorf("logger error: %w", err)
	}

	logger := logger.App

	// Construct the application.
	srv, err := server.NewServer(cfg, logger)
	if err != nil {
		return fmt.Errorf("construct server: %w", err)
	}

	// Handle operating-system termination signals.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	logger.Info("Magnetar server process initialized")

	// Run blocks until cancellation or a runtime failure.
	runErr := srv.Run(ctx)

	// Allow a bounded period for graceful shutdown.
	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	shutdownErr := srv.Shutdown(shutdownCtx)

	if runErr != nil && shutdownErr != nil {
		return fmt.Errorf(
			"server runtime failed: %w; shutdown failed: %v",
			runErr,
			shutdownErr,
		)
	}

	if runErr != nil {
		return fmt.Errorf("server runtime: %w", runErr)
	}

	if shutdownErr != nil {
		return fmt.Errorf("server shutdown: %w", shutdownErr)
	}

	return nil
}
