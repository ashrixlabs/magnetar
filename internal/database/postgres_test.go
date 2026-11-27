package database

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestOpenPostgres(t *testing.T) {
	dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
	}

	pgpool, err := Open(context.Background(), Config{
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
			db, err := Open(context.Background(), tt.cfg)
			if err == nil {
				db.Close()
				t.Fatal("expected error")
			}
		})
	}
}
