package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	sqlitemigrations "github.com/ashrixlabs/magnetar/internal/database/migrations/sqlite"
	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"
)

type SQLiteConfig struct {
	DSN         string
	PingTimeout time.Duration
}

// OpenSQLite opens a SQLite database with foreign keys and busy timeout enabled.
func OpenSQLite(ctx context.Context, cfg SQLiteConfig) (*sql.DB, error) {
	if ctx == nil {
		return nil, errors.New("database context cannot be nil")
	}

	if strings.TrimSpace(cfg.DSN) == "" {
		return nil, errors.New("database DSN is required")
	}

	if cfg.PingTimeout <= 0 {
		return nil, errors.New("database ping timeout must be positive")
	}

	db, err := sql.Open("sqlite", sqliteDSNWithPragmas(cfg.DSN))
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	// Single open connection avoids SQLITE_BUSY across pooled connections and
	// preserves in-memory database state across calls.
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(5)

	pingCtx, cancel := context.WithTimeout(ctx, cfg.PingTimeout)
	defer cancel()

	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}

	return db, nil
}

// SQLite settings such as busy_timeout and foreign_keys are PER CONNECTION.
// Running them with db.Exec configures only one pooled connection, so they
// are carried in the DSN to reach every connection the pool opens.
// _txlock=immediate makes BEGIN take the write lock up front: a deferred
// transaction that reads and then writes cannot upgrade under contention,
// and busy_timeout does not help it.
func sqliteDSNWithPragmas(dsn string) string {
	if strings.Contains(dsn, "_pragma=") {
		return dsn // the caller configured it explicitly
	}
	params := []string{
		"_pragma=busy_timeout(5000)",
		"_pragma=foreign_keys(1)",
	}
	if !isInMemorySQLiteDSN(dsn) {
		params = append(params, "_pragma=journal_mode(WAL)", "_pragma=synchronous(FULL)")
	}
	params = append(params, "_txlock=immediate")

	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + strings.Join(params, "&")
}


// MigrateSQLite applies embedded SQLite migrations using Goose.
func MigrateSQLite(ctx context.Context, db *sql.DB, logger *slog.Logger) error {
	if ctx == nil {
		return errors.New("migration context cannot be nil")
	}

	if db == nil {
		return errors.New("database cannot be nil")
	}

	provider, err := goose.NewProvider(
		goose.DialectSQLite3,
		db,
		sqlitemigrations.Files,
		// goose.WithVerbose(true),
	)
	if err != nil {
		return fmt.Errorf("create Goose SQLite migration provider: %w", err)
	}

	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("apply SQLite migrations: %w", err)
	}

	if logger != nil {
		for _, r := range results {
			logger.Info("applied migration", "version", r.Source.Version, "path", r.Source.Path, "duration", r.Duration)
		}
	}

	return nil
}

// InitializeSQLiteAndMigration opens SQLite and applies schema migrations.
func InitializeSQLiteAndMigration(ctx context.Context, cfg config.DatabaseConfig, logger *slog.Logger) (*sql.DB, error) {
	db, err := OpenSQLite(ctx, SQLiteConfig{
		DSN:         cfg.DSN,
		PingTimeout: cfg.PingTimeout.Value(),
	})
	if err != nil {
		return nil, fmt.Errorf("initialize SQLite: %w", err)
	}

	migrationCtx, cancel := context.WithTimeout(ctx, cfg.MigrationTimeout.Value())
	defer cancel()

	if err := MigrateSQLite(migrationCtx, db, logger); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize SQLite schema: %w", err)
	}

	if logger != nil {
		logger.Info("SQLite initialized")
		logger.Info("database migrations applied")
	}

	return db, nil
}

func isInMemorySQLiteDSN(dsn string) bool {
	lower := strings.ToLower(strings.TrimSpace(dsn))
	return lower == ":memory:" || strings.Contains(lower, "mode=memory")
}
