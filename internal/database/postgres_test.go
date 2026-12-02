package database

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

func TestMigrationsAreIdempotent(t *testing.T) {
	dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
	}

	db, err := OpenPostgres(context.Background(), Config{
		DSN:             dsn,
		MaxOpenConns:    5,
		MaxIdleConns:    2,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
		PingTimeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := Migrate(ctx, db, slog.Default()); err != nil {
		t.Fatalf("first migration run: %v", err)
	}

	if err := Migrate(ctx, db, slog.Default()); err != nil {
		t.Fatalf("second migration run: %v", err)
	}

	var count int
	err = db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM information_schema.tables
		WHERE table_schema = current_schema()
		  AND table_name IN (
		      'agents',
		      'sources',
		      'upload_sessions',
		      'content_objects',
		      'ingested_versions'
		  )
	`).Scan(&count)
	if err != nil {
		t.Fatalf("verify schema: %v", err)
	}

	if count != 5 {
		t.Fatalf("expected 5 application tables, got %d", count)
	}
}


func TestOpenPostgres(t *testing.T) {
	dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
	}

	pgpool, err := OpenPostgres(context.Background(), Config{
		DSN:             dsn,
		MaxOpenConns:    5,
		MaxIdleConns:    2,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
		PingTimeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	defer pgpool.Close()

	if err := pgpool.Ping(context.Background()); err != nil {
		t.Fatalf("ping PostgreSQL: %v", err)
	}

	stats := pgpool.Stat()

	if stats.MaxConns() != 5 {
		t.Fatalf("expected max open connections 5, got %d",
			stats.MaxConns())
	}
}

func TestOpenRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{
			name: "missing DSN",
			cfg: Config{
				MaxOpenConns:    5,
				ConnMaxLifetime: time.Minute,
				ConnMaxIdleTime: time.Minute,
				PingTimeout:     time.Second,
			},
		},
		{
			name: "zero max connections",
			cfg: Config{
				DSN:             "postgres://invalid",
				MaxOpenConns:    0,
				ConnMaxLifetime: time.Minute,
				ConnMaxIdleTime: time.Minute,
				PingTimeout:     time.Second,
			},
		},
		{
			name: "idle exceeds open",
			cfg: Config{
				DSN:             "postgres://invalid",
				MaxOpenConns:    2,
				MaxIdleConns:    3,
				ConnMaxLifetime: time.Minute,
				ConnMaxIdleTime: time.Minute,
				PingTimeout:     time.Second,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, err := OpenPostgres(context.Background(), tt.cfg)
			if err == nil {
				db.Close()
				t.Fatal("expected error")
			}
		})
	}
}
