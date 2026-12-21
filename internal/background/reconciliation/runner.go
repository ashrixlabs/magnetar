package reconciliation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

type RunObserver interface {
	RunFinished(result Result, took time.Duration, err error)
}


type RunnerConfig struct {
	Interval time.Duration
	Observer  RunObserver
}

type Runner struct {
	service *Service
	logger  *slog.Logger
	config  RunnerConfig
}

func NewRunner(
	service *Service,
	logger *slog.Logger,
	config RunnerConfig,
) (*Runner, error) {
	if service == nil {
		return nil, errors.New("reconciliation service is nil")
	}
	if config.Interval <= 0 {
		return nil, errors.New("reconciliation interval must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Runner{
		service: service,
		logger:  logger,
		config:  config,
	}, nil
}

func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("reconciliation context is nil")
	}

	ticker := time.NewTicker(r.config.Interval)
	defer ticker.Stop()

	// Run immediately on startup.
	if err := r.runOnce(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}

		r.logger.Error(
			"initial storage reconciliation failed",
			"error", err,
		)
	}

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			if err := r.runOnce(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}

				r.logger.Error(
					"storage reconciliation failed",
					"error", err,
				)
			}
		}
	}
}

func (r *Runner) runOnce(ctx context.Context) error {
	start := time.Now()

	result, err := r.service.RunOnce(ctx)
	if r.config.Observer != nil {
		r.config.Observer.RunFinished(result, time.Since(start), err)
	}
	if err != nil {
		return fmt.Errorf("run reconciliation: %w", err)
	}

	r.logger.Info(
		"storage reconciliation completed",
		"database_objects_scanned", result.DatabaseObjectsScanned,
		"s3_objects_scanned", result.S3ObjectsScanned,
		"issues_found", result.IssuesFound,
	)

	return nil
}
