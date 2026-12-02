package database

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"
)

func TestOpenAndMigrateSQLite_Idempotent(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	db, err := OpenSQLite(context.Background(), SQLiteConfig{
		DSN:         dbPath,
		PingTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open SQLite: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := MigrateSQLite(ctx, db, slog.Default()); err != nil {
		t.Fatalf("first SQLite migration run: %v", err)
	}

	if err := MigrateSQLite(ctx, db, slog.Default()); err != nil {
		t.Fatalf("second SQLite migration run: %v", err)
	}

	var count int
	err = db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM sqlite_master
		WHERE type = 'table'
		  AND name IN (
		      'agents',
		      'agent_configs',
		      'sources',
		      'upload_sessions',
		      'content_objects',
		      'ingested_versions'
		  )
	`).Scan(&count)
	if err != nil {
		t.Fatalf("verify sqlite schema: %v", err)
	}

	if count != 6 {
		t.Fatalf("expected 6 application tables, got %d", count)
	}

	var fkEnabled int
	if err := db.QueryRowContext(ctx, `PRAGMA foreign_keys;`).Scan(&fkEnabled); err != nil {
		t.Fatalf("query foreign_keys pragma: %v", err)
	}
	if fkEnabled != 1 {
		t.Fatalf("expected foreign_keys pragma = 1, got %d", fkEnabled)
	}
}

func TestOpenSQLite_RejectsInvalidConfig(t *testing.T) {
	if db, err := OpenSQLite(context.Background(), SQLiteConfig{PingTimeout: time.Second}); err == nil {
		db.Close()
		t.Fatal("expected error for missing DSN")
	}

	if db, err := OpenSQLite(context.Background(), SQLiteConfig{DSN: ":memory:", PingTimeout: 0}); err == nil {
		db.Close()
		t.Fatal("expected error for zero ping timeout")
	}
}
