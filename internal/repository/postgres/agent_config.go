package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type AgentConfigRepo struct {
	db *pgxpool.Pool
}

func NewAgentConfigRepo(db *pgxpool.Pool) *AgentConfigRepo {
	return &AgentConfigRepo{db: db}
}

func wrapNotFound(operation string, err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%s: %w", operation, errors.Join(repository.ErrNotFound, err))
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func (r *AgentConfigRepo) GetApplied(ctx context.Context, agentID string) (agent.AgentConfig, error) {
	var (
		result    agent.AgentConfig
		createdAt pgtype.Timestamptz
		updatedAt pgtype.Timestamptz
	)

	err := r.db.QueryRow(ctx, `
		SELECT
			a.id,
			a.config_revision,
			c.config,
			c.created_at,
            c.updated_at
		FROM agents a
		LEFT JOIN agent_configs c
			ON c.agent_id = a.id
			AND c.revision = a.config_revision
		WHERE a.id = $1
	`, agentID).Scan(
		&result.AgentID,
		&result.Revision,
		&result.Config,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get applied agent config", err)
	}

	if result.Revision == 0 {
		result.Config = json.RawMessage(`{}`)
		return result, nil
	}

	if result.Config == nil {
		return agent.AgentConfig{}, fmt.Errorf(
			"agent %s references missing applied config revision %d",
			agentID,
			result.Revision,
		)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		result.UpdatedAt = updatedAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) GetLatest(ctx context.Context, agentID string) (agent.AgentConfig, error) {
	var (
		result    agent.AgentConfig
		createdAt pgtype.Timestamptz
		updatedAt pgtype.Timestamptz
	)

	err := r.db.QueryRow(ctx, `
		SELECT
			a.id,
			COALESCE(c.revision, 0),
			COALESCE(c.config, '{}'::jsonb),
			c.created_at,
            c.updated_at
		FROM agents a
		LEFT JOIN LATERAL (
			SELECT revision, config, created_at, updated_at
			FROM agent_configs
			WHERE agent_id = a.id
			ORDER BY revision DESC
			LIMIT 1
		) c ON TRUE
		WHERE a.id = $1
	`, agentID).Scan(
		&result.AgentID,
		&result.Revision,
		&result.Config,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get latest agent config", err)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}

	if updatedAt.Valid {
		result.UpdatedAt = updatedAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) GetRevision(ctx context.Context, agentID string, revision int64) (agent.AgentConfig, error) {
	if revision <= 0 {
		return agent.AgentConfig{}, errors.New(
			"config revision must be greater than zero",
		)
	}

	var (
		result    agent.AgentConfig
		createdAt pgtype.Timestamptz
		updatedAt pgtype.Timestamptz
	)

	err := r.db.QueryRow(ctx, `
		SELECT agent_id, revision, config, created_at, updated_at
		FROM agent_configs
		WHERE agent_id = $1 AND revision = $2
	`, agentID, revision).Scan(
		&result.AgentID,
		&result.Revision,
		&result.Config,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get agent config revision", err)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		result.UpdatedAt = updatedAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (agent.AgentConfig, error) {
	if err := repository.ValidateAgentConfig(config); err != nil {
		return agent.AgentConfig{}, err
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("begin config revision transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	// Serialize publishers for this agent.
	// The agent's config_revision is NOT changed here.
	var appliedRevision int64
	err = tx.QueryRow(ctx, `
		SELECT config_revision
		FROM agents
		WHERE id = $1
		FOR UPDATE
	`, agentID).Scan(&appliedRevision)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("lock agent for config publication", err)
	}

	var latestRevision int64
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(revision), 0)
		FROM agent_configs
		WHERE agent_id = $1
	`, agentID).Scan(&latestRevision)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("get latest config revision: %w", err)
	}

	if latestRevision == math.MaxInt64 {
		return agent.AgentConfig{}, repository.ErrConfigRevisionOverflow
	}

	nextRevision := latestRevision + 1

	var result agent.AgentConfig
	var createdAt pgtype.Timestamptz
	var updatedAt pgtype.Timestamptz

	err = tx.QueryRow(ctx, `
		INSERT INTO agent_configs (agent_id, revision, config)
		VALUES ($1, $2, $3)
		RETURNING agent_id, revision, config, created_at, updated_at
	`, agentID, nextRevision, []byte(config)).Scan(
		&result.AgentID,
		&result.Revision,
		&result.Config,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("insert agent config revision: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return agent.AgentConfig{}, fmt.Errorf("commit config revision: %w", err)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}

	if updatedAt.Valid {
		result.UpdatedAt = updatedAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) UpdateAppliedRevision(ctx context.Context, agentID string, revision int64) error {
	if revision < 0 {
		return fmt.Errorf("applied config revision cannot be negative")
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin applied revision transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	// Locking the agent serializes acknowledgements with publication.
	var currentRevision int64
	err = tx.QueryRow(ctx, `
		SELECT config_revision
		FROM agents
		WHERE id = $1
		FOR UPDATE
	`, agentID).Scan(&currentRevision)
	if err != nil {
		return wrapNotFound("lock agent for applied revision", err)
	}

	// A delayed heartbeat must never move the applied revision backwards.
	if revision <= currentRevision {
		return tx.Commit(ctx)
	}

	// Revision zero represents the initial empty configuration.
	if revision > 0 {
		var exists bool
		err = tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM agent_configs
				WHERE agent_id = $1 AND revision = $2
			)
		`, agentID, revision).Scan(&exists)
		if err != nil {
			return fmt.Errorf("verify published config revision: %w", err)
		}

		if !exists {
			return fmt.Errorf(
				"%w: agent %s revision %d",
				repository.ErrRevisionNotPublished,
				agentID,
				revision,
			)
		}
	}

	_, err = tx.Exec(ctx, `
		UPDATE agents
		SET config_revision = $2,
		    updated_at = NOW()
		WHERE id = $1
	`, agentID, revision)
	if err != nil {
		return fmt.Errorf("update applied config revision: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit applied config revision: %w", err)
	}

	return nil
}

func (r *AgentConfigRepo) ListRevisions(ctx context.Context, agentID string, limit int, cursor string) (agent.ListConfigRevisionsResult, error) {
	limit = repository.ClampLimit(limit)

	var (
		hasCursor bool
		cursorRev int64
	)
	if cursor != "" {
		rev, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || rev <= 0 {
			return agent.ListConfigRevisionsResult{}, repository.ErrInvalidCursor
		}
		hasCursor = true
		cursorRev = rev
	}

	var (
		rows pgx.Rows
		err  error
	)
	if hasCursor {
		rows, err = r.db.Query(ctx, `
			SELECT agent_id, revision, config, created_at, updated_at
			FROM agent_configs
			WHERE agent_id = $1 AND revision < $2
			ORDER BY revision DESC
			LIMIT $3
		`, agentID, cursorRev, limit+1)
	} else {
		rows, err = r.db.Query(ctx, `
			SELECT agent_id, revision, config, created_at, updated_at
			FROM agent_configs
			WHERE agent_id = $1
			ORDER BY revision DESC
			LIMIT $2
		`, agentID, limit+1)
	}
	if err != nil {
		return agent.ListConfigRevisionsResult{}, fmt.Errorf("list agent config revisions: %w", err)
	}
	defer rows.Close()

	items := make([]agent.AgentConfig, 0, limit)
	for rows.Next() {
		var cfg agent.AgentConfig
		if err := rows.Scan(&cfg.AgentID, &cfg.Revision, &cfg.Config, &cfg.CreatedAt, &cfg.UpdatedAt); err != nil {
			return agent.ListConfigRevisionsResult{}, fmt.Errorf("scan agent config revision: %w", err)
		}
		items = append(items, cfg)
	}
	if err := rows.Err(); err != nil {
		return agent.ListConfigRevisionsResult{}, fmt.Errorf("iterate agent config revisions: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		nextCursor = strconv.FormatInt(items[len(items)-1].Revision, 10)
	}

	return agent.ListConfigRevisionsResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
