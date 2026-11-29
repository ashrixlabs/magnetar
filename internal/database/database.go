package database

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)


// To create a test for this
func InitializeDBAndMigration(ctx context.Context, cfg config.DatabaseConfig, logger *slog.Logger) (*pgxpool.Pool, error) {
	db, err := Open(ctx, Config{
		DSN:             cfg.DSN,
		MaxOpenConns:    cfg.MaxOpenConns,
		MaxIdleConns:    cfg.MaxIdleConns,
		ConnMaxLifetime: cfg.ConnMaxLifetime.Value(),
		ConnMaxIdleTime: cfg.ConnMaxIdleTime.Value(),
		PingTimeout:     cfg.PingTimeout.Value(),
	})
	if err != nil {
		return &pgxpool.Pool{}, fmt.Errorf("initialize PostgreSQL: %w", err)
	}

	migrationCtx, cancel := context.WithTimeout(
		ctx,
		cfg.MigrationTimeout.Value(),
	)
	defer cancel()

	if err := Migrate(migrationCtx, db, logger); err != nil {
		db.Close()
		return &pgxpool.Pool{}, fmt.Errorf("initialize database schema: %w", err)
	}

	logger.Info("PostgreSQL initialized")
	logger.Info("database migrations applied")

	return db, nil
}