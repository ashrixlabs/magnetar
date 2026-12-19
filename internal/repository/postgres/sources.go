package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type SourceRepo struct {
	db *pgxpool.Pool
}

func NewSourceRepo(db *pgxpool.Pool) *SourceRepo {
	return &SourceRepo{db: db}
}

func (r *SourceRepo) Create(ctx context.Context, params agent.CreateSourceParams) error {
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

func (r *SourceRepo) GetByID(ctx context.Context, id string) (agent.Source, error) {
	var source agent.Source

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
		return agent.Source{}, repository.ErrNotFound
	}
	if err != nil {
		return agent.Source{}, fmt.Errorf("get source: %w", err)
	}

	return source, nil
}

func (r *SourceRepo) ListByAgent(ctx context.Context, agentID string) ([]agent.Source, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, agent_id, name, root_path_label,
		       enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
		FROM sources
		WHERE agent_id = $1
		ORDER BY created_at, id
	`, agentID)
	if err != nil {
		return nil, fmt.Errorf("list sources by agent: %w", err)
	}
	defer rows.Close()

	sources := make([]agent.Source, 0)

	for rows.Next() {
		var source agent.Source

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

func (r *SourceRepo) ToggleEnabled(ctx context.Context, id string, enabled bool) error {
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

func (r *SourceRepo) List(ctx context.Context, filter agent.ListSourcesFilter) (agent.ListSourcesResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		clauses []string
		args    []any
		argIdx  = 1
	)
	if filter.AgentID != "" {
		clauses = append(clauses, fmt.Sprintf("agent_id = $%d", argIdx))
		args = append(args, filter.AgentID)
		argIdx++
	}
	if filter.IsActive != nil {
		clauses = append(clauses, fmt.Sprintf("enabled = $%d", argIdx))
		args = append(args, *filter.IsActive)
		argIdx++
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return agent.ListSourcesResult{}, err
		}
		clauses = append(clauses, fmt.Sprintf("(created_at, id) > ($%d, $%d::uuid)", argIdx, argIdx+1))
		args = append(args, t, id)
		argIdx += 2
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
		LIMIT $%d
	`, where, argIdx)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return agent.ListSourcesResult{}, fmt.Errorf("list sources: %w", err)
	}
	defer rows.Close()

	items := make([]agent.Source, 0, limit)
	for rows.Next() {
		var s agent.Source
		if err := rows.Scan(
			&s.ID,
			&s.AgentID,
			&s.Name,
			&s.RootPathLabel,
			&s.Enabled,
			&s.ScanIntervalSec,
			&s.MaxFileBytes,
			&s.CreatedAt,
			&s.UpdatedAt,
		); err != nil {
			return agent.ListSourcesResult{}, fmt.Errorf("scan source: %w", err)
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
		sets   []string
		args   []any
		argIdx = 1
	)
	if params.Name != nil {
		sets = append(sets, fmt.Sprintf("name = $%d", argIdx))
		args = append(args, *params.Name)
		argIdx++
	}
	if params.RootPathLabel != nil {
		sets = append(sets, fmt.Sprintf("root_path_label = $%d", argIdx))
		args = append(args, *params.RootPathLabel)
		argIdx++
	}
	if params.IsActive != nil {
		sets = append(sets, fmt.Sprintf("enabled = $%d", argIdx))
		args = append(args, *params.IsActive)
		argIdx++
	}
	if params.ScanIntervalSec != nil {
		sets = append(sets, fmt.Sprintf("scan_interval_sec = $%d", argIdx))
		args = append(args, *params.ScanIntervalSec)
		argIdx++
	}
	if params.MaxFileBytes != nil {
		sets = append(sets, fmt.Sprintf("max_file_bytes = $%d", argIdx))
		args = append(args, *params.MaxFileBytes)
		argIdx++
	}
	if len(sets) == 0 {
		return r.GetByID(ctx, params.ID)
	}

	sets = append(sets, "updated_at = NOW()")
	args = append(args, params.ID)

	query := fmt.Sprintf(`
		UPDATE sources
		SET %s
		WHERE id = $%d
		RETURNING id, agent_id, name, root_path_label,
		          enabled, scan_interval_sec, max_file_bytes, created_at, updated_at
	`, strings.Join(sets, ", "), argIdx)

	var s agent.Source
	err := r.db.QueryRow(ctx, query, args...).Scan(
		&s.ID,
		&s.AgentID,
		&s.Name,
		&s.RootPathLabel,
		&s.Enabled,
		&s.ScanIntervalSec,
		&s.MaxFileBytes,
		&s.CreatedAt,
		&s.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return agent.Source{}, repository.ErrNotFound
	}
	if err != nil {
		return agent.Source{}, fmt.Errorf("update source: %w", err)
	}
	return s, nil
}

func (r *SourceRepo) Delete(ctx context.Context, id string) error {
	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin delete source: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var inUse bool
	err = tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM ingested_versions WHERE source_id = $1
			UNION ALL
			SELECT 1 FROM upload_sessions WHERE source_id = $1
		)
	`, id).Scan(&inUse)
	if err != nil {
		return fmt.Errorf("check source references: %w", err)
	}
	if inUse {
		return agent.ErrSourceInUse
	}

	result, err := tx.Exec(ctx, `DELETE FROM sources WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete source: %w", err)
	}
	if err := affectedOne(result, "delete source"); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delete source: %w", err)
	}
	return nil
}
