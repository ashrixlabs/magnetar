package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type CreateSourceParams struct {
	ID              string
	AgentID         string
	Name            string
	RootPathLabel   string
	ScanIntervalSec int32
	MaxFileBytes    int64
}

type Source struct {
	ID              string
	AgentID         string
	Name            string
	RootPathLabel   string
	Enabled         bool
	ScanIntervalSec int32
	MaxFileBytes    int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type SourceRepository interface {
	Create(ctx context.Context, params CreateSourceParams) error
	GetByID(ctx context.Context, id string) (Source, error)
	ListByAgent(ctx context.Context, agentID string) ([]Source, error)
	SetEnabled(ctx context.Context, id string, enabled bool) error
}



type SourceRepo struct {
	db *pgxpool.Pool
}

func (r *SourceRepo) Create(ctx context.Context, params CreateSourceParams,
) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO sources (id, agent_id, name, root_path_label, scan_interval_sec, max_file_bytes)
		VALUES ($1, $2, $3, $4, $5, $6)
	`,
		params.ID,
		params.AgentID,
		params.Name,
		params.RootPathLabel,
		params.ScanIntervalSec,
		params.MaxFileBytes,
	)
	if err != nil {
		return fmt.Errorf("create source: %w", err)
	}

	return nil
}

func (r *SourceRepo) GetByID(ctx context.Context, id string) (Source, error) {
	var source Source

	err := r.db.QueryRow(ctx, `
		SELECT id, agent_id, name, root_path_label,
		       enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		WHERE id = $1
	`, id).Scan(
		&source.ID,
		&source.AgentID,
		&source.Name,
		&source.RootPathLabel,
		&source.Enabled,
		&source.ScanIntervalSec,
		&source.MaxFileBytes,
		&source.CreatedAt,
		&source.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Source{}, ErrNotFound
	}
	if err != nil {
		return Source{}, fmt.Errorf("get source: %w", err)
	}

	return source, nil
}

func (r *SourceRepo) ListByAgent(ctx context.Context, agentID string) ([]Source, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, agent_id, name, root_path_label,
		       enabled,scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		WHERE agent_id = $1
		ORDER BY created_at, id
	`, agentID)
	if err != nil {
		return nil, fmt.Errorf("list sources by agent: %w", err)
	}
	defer rows.Close()

	sources := make([]Source, 0)

	for rows.Next() {
		var source Source

		if err := rows.Scan(
			&source.ID,
			&source.AgentID,
			&source.Name,
			&source.RootPathLabel,
			&source.Enabled,
			&source.ScanIntervalSec,
			&source.MaxFileBytes,
			&source.CreatedAt,
			&source.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan source: %w", err)
		}

		sources = append(sources, source)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sources: %w", err)
	}

	return sources, nil
}

func (r *SourceRepo) SetEnabled(ctx context.Context, id string, enabled bool) error {
	result, err := r.db.Exec(ctx, `
		UPDATE sources
		SET enabled = $2, updated_at = NOW()
		WHERE id = $1
	`, id, enabled)
	if err != nil {
		return fmt.Errorf("set source enabled: %w", err)
	}

	return affectedOne(result, "set source enabled")
}

var _ SourceRepository = (*SourceRepo)(nil)
