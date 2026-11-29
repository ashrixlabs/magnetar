package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/ashrixlabs/magnetar/internal/database/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

type gooseSlogAdapter struct {
	l *slog.Logger
}
func (a *gooseSlogAdapter) Fatalf(format string, v ...any) {
	a.l.Error(fmt.Sprintf(format, v...))
	os.Exit(1)
}

func (a *gooseSlogAdapter) Printf(format string, v ...any) {
	a.l.Info(fmt.Sprintf(format, v...))
}

func Migrate(ctx context.Context, db *pgxpool.Pool, logger *slog.Logger) error {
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
		// goose.WithLogger(&gooseSlogAdapter{l: logger}),
		goose.WithVerbose(true),
	)
	if err != nil {
		return fmt.Errorf("create Goose migration provider: %w", err)
	}

	results, err := provider.Up(ctx)

	if err != nil {
		return fmt.Errorf("create Goose migration provider: %w", err)
	}

	for _, r := range results {
		logger.Info("applied migration", "version", r.Source.Version, "path", r.Source.Path, "duration", r.Duration)
	}

	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply database migrations: %w", err)
	}

	return nil
}
