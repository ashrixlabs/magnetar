package database

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
	PingTimeout     time.Duration
}

func Open(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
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
