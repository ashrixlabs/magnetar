package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type SourceRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func NewSourceRepo(db *sql.DB) *SourceRepo {
	return &SourceRepo{db: db}
}

func (r *SourceRepo) Create(ctx context.Context, params agent.CreateSourceParams) error {
	now := formatTime(time.Now())

	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	_, err := r.db.ExecContext(ctx, `
		INSERT INTO sources (
			id, agent_id, name, root_path_label, scan_interval_sec, max_file_bytes, created_at, updated_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`,
		params.ID,
		params.AgentID,
		params.Name,
		params.RootPathLabel,
		params.ScanIntervalSec,
		params.MaxFileBytes,
		now,
		now,
	)
	if err != nil {
		return fmt.Errorf("create source: %w", err)
	}

	return nil
}

func (r *SourceRepo) GetByID(ctx context.Context, id string) (agent.Source, error) {
	var source agent.Source
	var createdRaw string
	var updatedRaw string

	err := r.db.QueryRowContext(ctx, `
		SELECT id, agent_id, name, root_path_label,
		       enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		WHERE id = ?
	`, id).Scan(
		&source.ID,
		&source.AgentID,
		&source.Name,
		&source.RootPathLabel,
		&source.Enabled,
		&source.ScanIntervalSec,
		&source.MaxFileBytes,
		&createdRaw,
		&updatedRaw,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return agent.Source{}, repository.ErrNotFound
	}
	if err != nil {
		return agent.Source{}, fmt.Errorf("get source: %w", err)
	}

	source.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return agent.Source{}, fmt.Errorf("parse source created_at: %w", err)
	}

	source.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return agent.Source{}, fmt.Errorf("parse source updated_at: %w", err)
	}

	return source, nil
}

func (r *SourceRepo) ListByAgent(ctx context.Context, agentID string) ([]agent.Source, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, agent_id, name, root_path_label,
		       enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		WHERE agent_id = ?
		ORDER BY created_at, id
	`, agentID)
	if err != nil {
		return nil, fmt.Errorf("list sources by agent: %w", err)
	}
	defer rows.Close()

	sources := make([]agent.Source, 0)

	for rows.Next() {
		var source agent.Source
		var createdRaw string
		var updatedRaw string

		if err := rows.Scan(
			&source.ID,
			&source.AgentID,
			&source.Name,
			&source.RootPathLabel,
			&source.Enabled,
			&source.ScanIntervalSec,
			&source.MaxFileBytes,
			&createdRaw,
			&updatedRaw,
		); err != nil {
			return nil, fmt.Errorf("scan source: %w", err)
		}

		source.CreatedAt, err = parseTime(createdRaw)
		if err != nil {
			return nil, fmt.Errorf("parse source created_at: %w", err)
		}

		source.UpdatedAt, err = parseTime(updatedRaw)
		if err != nil {
			return nil, fmt.Errorf("parse source updated_at: %w", err)
		}

		sources = append(sources, source)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sources: %w", err)
	}

	return sources, nil
}

func (r *SourceRepo) ToggleEnabled(ctx context.Context, id string, enabled bool) error {
	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	result, err := r.db.ExecContext(ctx, `
		UPDATE sources
		SET enabled = ?, updated_at = ?
		WHERE id = ?
	`, enabled, formatTime(time.Now()), id)
	if err != nil {
		return fmt.Errorf("set source enabled: %w", err)
	}

	return affectedOne(result, "set source enabled")
}
