package database

import (
	"context"
	"errors"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/database/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return errors.New("migration context cannot be nil")
	}

	if db == nil {
		return errors.New("database cannot be nil")
	}

	sqlDB := stdlib.OpenDBFromPool(db)
	defer sqlDB.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		sqlDB,
		migrations.Files,
	)
	if err != nil {
		return fmt.Errorf("create Goose migration provider: %w", err)
	}

	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply database migrations: %w", err)
	}

	return nil
}
