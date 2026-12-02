package factory

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/postgres"
	"github.com/ashrixlabs/magnetar/internal/repository/sqlite"
)

// Open initializes the configured database backend, applies migrations, and constructs repositories.
func Open(ctx context.Context, cfg config.DatabaseConfig, logger *slog.Logger) (*repository.Repositories, func() error, error) {
	if logger == nil {
		logger = slog.Default()
	}

	switch driver := strings.ToLower(strings.TrimSpace(cfg.Driver)); driver {
	case "", "postgres":
		db, err := database.InitializeDBAndMigration(ctx, cfg, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize DB/Migration: %w", err)
		}

		repos, err := postgres.NewRepositories(db)
		if err != nil {
			db.Close()
			return nil, nil, fmt.Errorf("initialize postgres repositories: %w", err)
		}

		if err := repos.Validate(); err != nil {
			db.Close()
			return nil, nil, fmt.Errorf("validate postgres repositories: %w", err)
		}

		return repos, func() error {
			db.Close()
			return nil
		}, nil

	case "sqlite":
		db, err := database.InitializeSQLiteAndMigration(ctx, cfg, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize SQLite/Migration: %w", err)
		}

		repos, err := sqlite.NewRepositories(db)
		if err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("initialize sqlite repositories: %w", err)
		}

		if err := repos.Validate(); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("validate sqlite repositories: %w", err)
		}

		return repos, db.Close, nil

	default:
		return nil, nil, fmt.Errorf("unsupported database driver %q", cfg.Driver)
	}
}
