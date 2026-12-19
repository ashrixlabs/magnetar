package factory

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository/postgres"
	"github.com/ashrixlabs/magnetar/internal/repository/sqlite"
)

// Compile time checks: both postgres and sqlite

var (
	_ AgentRepository           = (*postgres.AgentRepo)(nil)
	_ AgentRepository           = (*sqlite.AgentRepo)(nil)
	_ AgentConfigRepository     = (*postgres.AgentConfigRepo)(nil)
	_ AgentConfigRepository     = (*sqlite.AgentConfigRepo)(nil)
	_ SourceRepository          = (*postgres.SourceRepo)(nil)
	_ SourceRepository          = (*sqlite.SourceRepo)(nil)
	_ UploadSessionRepository   = (*postgres.UploadSessionRepo)(nil)
	_ UploadSessionRepository   = (*sqlite.UploadSessionRepo)(nil)
	_ ContentObjectRepository   = (*postgres.ContentObjectRepo)(nil)
	_ ContentObjectRepository   = (*sqlite.ContentObjectRepo)(nil)
	_ IngestedVersionRepository = (*postgres.IngestedVersionRepo)(nil)
	_ IngestedVersionRepository = (*sqlite.IngestedVersionRepo)(nil)
)

// Repositories aggregates all repository interfaces required by server services.
type Repositories struct {
	Agents         AgentRepository
	AgentConfigs   AgentConfigRepository
	Sources        SourceRepository
	UploadSessions UploadSessionRepository
	ContentObjects ContentObjectRepository
	Versions       IngestedVersionRepository
	Ping           func(ctx context.Context) error
}

// Open initializes the configured database backend, applies migrations, and constructs repositories.
func Open(ctx context.Context, cfg config.DatabaseConfig, logger *slog.Logger) (*Repositories, func() error, error) {
	if logger == nil {
		logger = slog.Default()
	}

	switch driver := strings.ToLower(strings.TrimSpace(cfg.Driver)); driver {
	case "", "postgres":
		db, err := database.InitializeDBAndMigration(ctx, cfg, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize DB/Migration: %w", err)
		}

		repos := &Repositories{
			Agents:         postgres.NewAgentRepo(db),
			AgentConfigs:   postgres.NewAgentConfigRepo(db),
			Sources:        postgres.NewSourceRepo(db),
			UploadSessions: postgres.NewUploadSessionRepo(db),
			ContentObjects: postgres.NewContentObjectRepo(db),
			Versions:       postgres.NewIngestedVersionRepo(db),
			Ping:           db.Ping,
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

		repos := &Repositories{
			Agents:         sqlite.NewAgentRepo(db),
			AgentConfigs:   sqlite.NewAgentConfigRepo(db),
			Sources:        sqlite.NewSourceRepo(db),
			UploadSessions: sqlite.NewUploadSessionRepo(db),
			ContentObjects: sqlite.NewContentObjectRepo(db),
			Versions:       sqlite.NewIngestedVersionRepo(db),
			Ping:           db.PingContext,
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
