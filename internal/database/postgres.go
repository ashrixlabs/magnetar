package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/database/migrations/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

type Config struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
	PingTimeout     time.Duration
}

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

	defer func() {
		_ = sqlDB.Close()
	}()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		sqlDB,
		migrations.Files,
		// goose.WithLogger(&gooseSlogAdapter{l: logger}),
		// goose.WithVerbose(true),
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

func OpenPostgres(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	if ctx == nil {
		return nil, errors.New("database context cannot be nil")
	}

	if cfg.DSN == "" {
		return nil, errors.New("database DSN is required")
	}

	if cfg.MaxOpenConns <= 0 {
		return nil, errors.New("max open connections must be positive")
	}

	if cfg.MaxIdleConns < 0 {
		return nil, errors.New("max idle connections cannot be negative")
	}

	if cfg.MaxIdleConns > cfg.MaxOpenConns {
		return nil, errors.New("max idle connections cannot exceed max open connections")
	}

	if cfg.ConnMaxLifetime <= 0 {
		return nil, errors.New("connection max lifetime must be positive")
	}

	if cfg.ConnMaxIdleTime <= 0 {
		return nil, errors.New("connection max idle time must be positive")
	}

	if cfg.PingTimeout <= 0 {
		return nil, errors.New("database ping timeout must be positive")
	}

	poolConfig, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, errors.New("db dsn invalid")
	}

	poolConfig.MaxConns = int32(cfg.MaxOpenConns)
	poolConfig.MaxConnLifetime = cfg.ConnMaxLifetime
	poolConfig.MaxConnIdleTime = cfg.ConnMaxIdleTime

	pool, err := pgxpool.NewWithConfig(
		ctx,
		poolConfig,
	)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, cfg.PingTimeout)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()

		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}

// To create a test for this
func InitializeDBAndMigration(ctx context.Context, cfg config.DatabaseConfig, logger *slog.Logger) (*pgxpool.Pool, error) {
	db, err := OpenPostgres(ctx, Config{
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
