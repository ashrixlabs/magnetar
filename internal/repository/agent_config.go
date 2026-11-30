package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalidConfig          = errors.New("invalid agent config")
	ErrRevisionNotPublished   = errors.New("configuration revision has not been published")
	ErrConfigRevisionOverflow = errors.New("configuration revision overflow")
)

type AgentConfigRepo struct {
	db *pgxpool.Pool
}

func (r *AgentConfigRepo) GetApplied(ctx context.Context, agentID string) (management.AgentConfig, error) {
	var (
		result    management.AgentConfig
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
		return management.AgentConfig{}, fmt.Errorf("get applied agent config: %w", err)
	}

	if result.Revision == 0 {
		result.Config = json.RawMessage(`{}`)
		return result, nil
	}

	if result.Config == nil {
		return management.AgentConfig{}, fmt.Errorf(
			"agent %s references missing applied config revision %d",
			agentID,
			result.Revision,
		)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}
	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) GetLatest(ctx context.Context, agentID string) (management.AgentConfig, error) {
	var (
		result    management.AgentConfig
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
		return management.AgentConfig{}, fmt.Errorf("get latest agent config: %w", err)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) GetRevision(ctx context.Context, agentID string, revision int64) (management.AgentConfig, error) {
	if revision <= 0 {
		return management.AgentConfig{}, errors.New(
			"config revision must be greater than zero",
		)
	}

	var (
		result    management.AgentConfig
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
		return management.AgentConfig{}, fmt.Errorf("get agent config revision: %w", err)
	}

	if createdAt.Valid {
		result.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		result.UpdatedAt = updatedAt.Time
	}

	return result, nil
}

func (r *AgentConfigRepo) CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (management.AgentConfig, error) {
	if err := validateAgentConfig(config); err != nil {
		return management.AgentConfig{}, err
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return management.AgentConfig{}, fmt.Errorf("begin config revision transaction: %w", err)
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
		return management.AgentConfig{}, fmt.Errorf("lock agent for config publication: %w", err)
	}

	var latestRevision int64
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(revision), 0)
		FROM agent_configs
		WHERE agent_id = $1
	`, agentID).Scan(&latestRevision)
	if err != nil {
		return management.AgentConfig{}, fmt.Errorf("get latest config revision: %w", err)
	}

	if latestRevision == math.MaxInt64 {
		return management.AgentConfig{}, ErrConfigRevisionOverflow
	}

	nextRevision := latestRevision + 1

	var result management.AgentConfig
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
		return management.AgentConfig{}, fmt.Errorf("insert agent config revision: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return management.AgentConfig{}, fmt.Errorf("commit config revision: %w", err)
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
		return fmt.Errorf("lock agent for applied revision: %w", err)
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
				ErrRevisionNotPublished,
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

func validateAgentConfig(config json.RawMessage) error {

	if len(config) == 0 {
		return fmt.Errorf("%w: config is empty", ErrInvalidConfig)
	}

	if !json.Valid(config) {
		return errors.New("invalid agent configuration JSON")
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(config, &object); err != nil || object == nil {
		return errors.New("agent configuration must be a JSON object")
	}

	if object == nil {
		return fmt.Errorf("%w: root must be a JSON object", ErrInvalidConfig)
	}

	return nil
}
