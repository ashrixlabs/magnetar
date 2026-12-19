package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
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

func (r *SourceRepo) List(ctx context.Context, filter agent.ListSourcesFilter) (agent.ListSourcesResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		clauses []string
		args    []any
	)
	if filter.AgentID != "" {
		clauses = append(clauses, "agent_id = ?")
		args = append(args, filter.AgentID)
	}
	if filter.IsActive != nil {
		clauses = append(clauses, "enabled = ?")
		args = append(args, *filter.IsActive)
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return agent.ListSourcesResult{}, err
		}
		ts := formatTime(t)
		clauses = append(clauses, "((created_at > ?) OR (created_at = ? AND id > ?))")
		args = append(args, ts, ts, id)
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit+1)

	query := fmt.Sprintf(`
		SELECT id, agent_id, name, root_path_label,
		       enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		%s
		ORDER BY created_at ASC, id ASC
		LIMIT ?
	`, where)

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return agent.ListSourcesResult{}, fmt.Errorf("list sources: %w", err)
	}
	defer rows.Close()

	items := make([]agent.Source, 0, limit)
	for rows.Next() {
		var s agent.Source
		var createdRaw, updatedRaw string
		if err := rows.Scan(
			&s.ID,
			&s.AgentID,
			&s.Name,
			&s.RootPathLabel,
			&s.Enabled,
			&s.ScanIntervalSec,
			&s.MaxFileBytes,
			&createdRaw,
			&updatedRaw,
		); err != nil {
			return agent.ListSourcesResult{}, fmt.Errorf("scan source: %w", err)
		}
		if s.CreatedAt, err = parseTime(createdRaw); err != nil {
			return agent.ListSourcesResult{}, fmt.Errorf("parse source created_at: %w", err)
		}
		if s.UpdatedAt, err = parseTime(updatedRaw); err != nil {
			return agent.ListSourcesResult{}, fmt.Errorf("parse source updated_at: %w", err)
		}
		items = append(items, s)
	}
	if err := rows.Err(); err != nil {
		return agent.ListSourcesResult{}, fmt.Errorf("iterate sources: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		nextCursor = repository.EncodeTimeIDCursor(last.CreatedAt, last.ID)
	}

	return agent.ListSourcesResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}

func (r *SourceRepo) Update(ctx context.Context, params agent.UpdateSourceParams) (agent.Source, error) {
	var (
		sets []string
		args []any
	)
	if params.Name != nil {
		sets = append(sets, "name = ?")
		args = append(args, *params.Name)
	}
	if params.RootPathLabel != nil {
		sets = append(sets, "root_path_label = ?")
		args = append(args, *params.RootPathLabel)
	}
	if params.IsActive != nil {
		sets = append(sets, "enabled = ?")
		args = append(args, *params.IsActive)
	}
	if params.ScanIntervalSec != nil {
		sets = append(sets, "scan_interval_sec = ?")
		args = append(args, *params.ScanIntervalSec)
	}
	if params.MaxFileBytes != nil {
		sets = append(sets, "max_file_bytes = ?")
		args = append(args, *params.MaxFileBytes)
	}
	if len(sets) == 0 {
		return r.GetByID(ctx, params.ID)
	}

	sets = append(sets, "updated_at = ?")
	args = append(args, formatTime(time.Now()), params.ID)

	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	query := fmt.Sprintf(`UPDATE sources SET %s WHERE id = ?`, strings.Join(sets, ", "))
	result, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return agent.Source{}, fmt.Errorf("update source: %w", err)
	}
	if err := affectedOne(result, "update source"); err != nil {
		return agent.Source{}, err
	}
	return r.GetByID(ctx, params.ID)
}

func (r *SourceRepo) Delete(ctx context.Context, id string) error {
	return withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		var inUse bool
		err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM ingested_versions WHERE source_id = ?
				UNION ALL
				SELECT 1 FROM upload_sessions WHERE source_id = ?
			)
		`, id, id).Scan(&inUse)
		if err != nil {
			return fmt.Errorf("check source references: %w", err)
		}
		if inUse {
			return agent.ErrSourceInUse
		}

		result, err := tx.ExecContext(ctx, `DELETE FROM sources WHERE id = ?`, id)
		if err != nil {
			return fmt.Errorf("delete source: %w", err)
		}
		return affectedOne(result, "delete source")
	})
}
