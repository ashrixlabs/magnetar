package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/state/migrations"
	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"
)

var (
	ErrNotFound         = errors.New("state record not found")
	ErrInvalidState     = errors.New("invalid state transition")
	ErrStaleGeneration  = errors.New("stale observation generation")
	ErrStaleRevision    = errors.New("stale source configuration revision")
	ErrOffsetRegression = errors.New("durable offset cannot decrease")
)

type Store struct {
	db *sql.DB
}

type SQLiteConfig struct {
	DSN         string
	PingTimeout time.Duration
}

// OpenSQLite opens a SQLite database with foreign keys and busy timeout enabled.
func OpenStore(ctx context.Context, logger *slog.Logger, cfg SQLiteConfig) (*Store, error) {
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

	migrationCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	provider, err := goose.NewProvider(
		goose.DialectSQLite3,
		db,
		migrations.Files,
		// goose.WithVerbose(true),
	)
	if err != nil {
		return nil, fmt.Errorf("create Goose SQLite migration provider: %w", err)
	}

	results, err := provider.Up(migrationCtx)
	if err != nil {
		return nil, fmt.Errorf("apply SQLite migrations: %w", err)
	}

	if logger != nil {
		for _, r := range results {
			logger.Info("applied migration", "version", r.Source.Version, "path", r.Source.Path, "duration", r.Duration)
		}
	}

	return &Store{db: db}, nil
}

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

func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) DB() *sql.DB {
	return s.db
}

func now() int64 {
	return time.Now().UnixNano()
}

func isInMemorySQLiteDSN(dsn string) bool {
	lower := strings.ToLower(strings.TrimSpace(dsn))
	return lower == ":memory:" || strings.Contains(lower, "mode=memory")
}
