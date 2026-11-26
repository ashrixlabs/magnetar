package database


import (
    "context"
    "fmt"
    "time"

    "github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
    URL             string
    MaxConns        int32
    MinConns        int32
    MaxConnLifetime time.Duration
    MaxConnIdleTime time.Duration
    HealthCheckTime time.Duration
}

func Open(
    ctx context.Context,
    cfg Config,
) (*pgxpool.Pool, error) {
    poolConfig, err := pgxpool.ParseConfig(cfg.URL)
    if err != nil {
        return nil, fmt.Errorf(
            "parse postgres config: %w",
            err,
        )
    }

    poolConfig.MaxConns = cfg.MaxConns
    poolConfig.MinConns = cfg.MinConns
    poolConfig.MaxConnLifetime = cfg.MaxConnLifetime
    poolConfig.MaxConnIdleTime = cfg.MaxConnIdleTime
    poolConfig.HealthCheckPeriod = cfg.HealthCheckTime

    pool, err := pgxpool.NewWithConfig(
        ctx,
        poolConfig,
    )
    if err != nil {
        return nil, fmt.Errorf(
            "create postgres pool: %w",
            err,
        )
    }

    pingCtx, cancel := context.WithTimeout(
        ctx,
        5*time.Second,
    )
    defer cancel()

    if err := pool.Ping(pingCtx); err != nil {
        pool.Close()

        return nil, fmt.Errorf(
            "ping postgres: %w",
            err,
        )
    }

    return pool, nil
}
