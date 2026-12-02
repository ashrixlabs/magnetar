package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/repository"
)

const timeLayout = "2006-01-02T15:04:05.000000000Z"

// NewRepositories constructs a SQLite-backed repository bundle implementing repository interfaces.
func NewRepositories(db *sql.DB) (*repository.Repositories, error) {
	if db == nil {
		return nil, errors.New("database cannot be nil")
	}

	writeMu := &sync.Mutex{}

	return &repository.Repositories{
		Agents:         &AgentRepo{db: db, writeMu: writeMu},
		AgentConfigs:   &AgentConfigRepo{db: db, writeMu: writeMu},
		Sources:        &SourceRepo{db: db, writeMu: writeMu},
		UploadSessions: &UploadSessionRepo{db: db, writeMu: writeMu},
		ContentObjects: &ContentObjectRepo{db: db},
		Versions:       &IngestedVersionRepo{db: db, writeMu: writeMu},
	}, nil
}

func withWriteTx(ctx context.Context, db *sql.DB, mu *sync.Mutex, fn func(*sql.Tx) error) error {
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if err := fn(tx); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

func affectedOne(result sql.Result, operation string) error {
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s: rows affected: %w", operation, err)
	}

	if n == 0 {
		return repository.ErrNotFound
	}
	if n > 1 {
		return fmt.Errorf("%s: expected one affected row, got %d", operation, n)
	}
	return nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(raw string) (time.Time, error) {
	// Strip Go's monotonic clock suffix if a raw time.Time was formatted via String().
	if idx := strings.Index(raw, " m="); idx != -1 {
		raw = raw[:idx]
	}

	layouts := []string{
		timeLayout,
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05 -0700 MST",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}

	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return parsed.UTC(), nil
		}
	}

	return time.Time{}, fmt.Errorf("parse sqlite timestamp %q", raw)
}

func parseNullTime(ns sql.NullString) (*time.Time, error) {
	if !ns.Valid || ns.String == "" {
		return nil, nil
	}
	t, err := parseTime(ns.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}
