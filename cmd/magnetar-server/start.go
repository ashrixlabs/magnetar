package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/logger"
	"github.com/ashrixlabs/magnetar/internal/server"
)

func runServer(args []string) error {
	fs := flag.NewFlagSet("magnetar-server", flag.ContinueOnError)

	configPath := fs.String(
		"config",
		"configs/magnetar.yaml",
		"path to Magnetar server configuration",
	)

	if err := fs.Parse(args); err != nil {
		return err
	}

	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	// Load and validate configuration.
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	// Initialize structured logging.
	if err := logger.Init("INFO"); err != nil {
		return fmt.Errorf("logger error: %w", err)
	}

	logger := logger.App

	// Handle operating-system termination signals.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Construct the application.
	srv, err := server.NewServer(ctx, cfg, logger)
	if err != nil {
		return fmt.Errorf("construct server: %w", err)
	}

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

	var errs []error
	if runErr != nil {
		errs = append(errs, fmt.Errorf("server runtime: %w", runErr))
	}
	if shutdownErr != nil {
		errs = append(errs, fmt.Errorf("server shutdown: %w", shutdownErr))
	}
	return errors.Join(errs...) // nil when both are nil
}
