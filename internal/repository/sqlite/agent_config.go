package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type AgentConfigRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func NewAgentConfigRepo(db *sql.DB) *AgentConfigRepo {
	return &AgentConfigRepo{db: db}
}

func wrapNotFound(operation string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%s: %w", operation, errors.Join(repository.ErrNotFound, err))
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func (r *AgentConfigRepo) GetApplied(ctx context.Context, agentID string) (agent.AgentConfig, error) {
	var (
		result     agent.AgentConfig
		configRaw  sql.NullString
		createdRaw sql.NullString
		updatedRaw sql.NullString
	)

	err := r.db.QueryRowContext(ctx, `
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
		WHERE a.id = ?
	`, agentID).Scan(
		&result.AgentID,
		&result.Revision,
		&configRaw,
		&createdRaw,
		&updatedRaw,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get applied agent config", err)
	}

	if result.Revision == 0 {
		result.Config = json.RawMessage(`{}`)
		return result, nil
	}

	if !configRaw.Valid {
		return agent.AgentConfig{}, fmt.Errorf(
			"agent %s references missing applied config revision %d",
			agentID,
			result.Revision,
		)
	}

	result.Config = json.RawMessage(configRaw.String)

	createdAt, err := parseNullTime(createdRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse applied config created_at: %w", err)
	}
	if createdAt != nil {
		result.CreatedAt = *createdAt
	}

	updatedAt, err := parseNullTime(updatedRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse applied config updated_at: %w", err)
	}
	if updatedAt != nil {
		result.UpdatedAt = *updatedAt
	}

	return result, nil
}

func (r *AgentConfigRepo) GetLatest(ctx context.Context, agentID string) (agent.AgentConfig, error) {
	var (
		result     agent.AgentConfig
		configStr  string
		createdRaw sql.NullString
		updatedRaw sql.NullString
	)

	err := r.db.QueryRowContext(ctx, `
		SELECT
			a.id,
			COALESCE(c.revision, 0),
			COALESCE(c.config, '{}'),
			c.created_at,
			c.updated_at
		FROM agents a
		LEFT JOIN agent_configs c
			ON c.agent_id = a.id
			AND c.revision = (
				SELECT MAX(revision)
				FROM agent_configs
				WHERE agent_id = a.id
			)
		WHERE a.id = ?
	`, agentID).Scan(
		&result.AgentID,
		&result.Revision,
		&configStr,
		&createdRaw,
		&updatedRaw,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get latest agent config", err)
	}

	result.Config = json.RawMessage(configStr)

	createdAt, err := parseNullTime(createdRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse latest config created_at: %w", err)
	}
	if createdAt != nil {
		result.CreatedAt = *createdAt
	}

	updatedAt, err := parseNullTime(updatedRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse latest config updated_at: %w", err)
	}
	if updatedAt != nil {
		result.UpdatedAt = *updatedAt
	}

	return result, nil
}

func (r *AgentConfigRepo) GetRevision(ctx context.Context, agentID string, revision int64) (agent.AgentConfig, error) {
	if revision <= 0 {
		return agent.AgentConfig{}, errors.New("config revision must be greater than zero")
	}

	var (
		result     agent.AgentConfig
		configStr  string
		createdRaw string
		updatedRaw string
	)

	err := r.db.QueryRowContext(ctx, `
		SELECT agent_id, revision, config, created_at, updated_at
		FROM agent_configs
		WHERE agent_id = ? AND revision = ?
	`, agentID, revision).Scan(
		&result.AgentID,
		&result.Revision,
		&configStr,
		&createdRaw,
		&updatedRaw,
	)
	if err != nil {
		return agent.AgentConfig{}, wrapNotFound("get agent config revision", err)
	}

	result.Config = json.RawMessage(configStr)

	result.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse config created_at: %w", err)
	}

	result.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return agent.AgentConfig{}, fmt.Errorf("parse config updated_at: %w", err)
	}

	return result, nil
}

func (r *AgentConfigRepo) CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (agent.AgentConfig, error) {
	if err := repository.ValidateAgentConfig(config); err != nil {
		return agent.AgentConfig{}, err
	}

	var result agent.AgentConfig

	err := withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		var appliedRevision int64
		err := tx.QueryRowContext(ctx, `
			SELECT config_revision
			FROM agents
			WHERE id = ?
		`, agentID).Scan(&appliedRevision)
		if err != nil {
			return wrapNotFound("lock agent for config publication", err)
		}

		var latestRevision int64
		err = tx.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(revision), 0)
			FROM agent_configs
			WHERE agent_id = ?
		`, agentID).Scan(&latestRevision)
		if err != nil {
			return fmt.Errorf("get latest config revision: %w", err)
		}

		if latestRevision == math.MaxInt64 {
			return repository.ErrConfigRevisionOverflow
		}

		nextRevision := latestRevision + 1
		now := time.Now().UTC()
		nowStr := formatTime(now)

		_, err = tx.ExecContext(ctx, `
			INSERT INTO agent_configs (agent_id, revision, config, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?)
		`, agentID, nextRevision, string(config), nowStr, nowStr)
		if err != nil {
			return fmt.Errorf("insert agent config revision: %w", err)
		}

		result = agent.AgentConfig{
			AgentID:   agentID,
			Revision:  nextRevision,
			Config:    append(json.RawMessage(nil), config...),
			CreatedAt: now,
			UpdatedAt: now,
		}
		return nil
	})
	if err != nil {
		return agent.AgentConfig{}, err
	}

	return result, nil
}

func (r *AgentConfigRepo) UpdateAppliedRevision(ctx context.Context, agentID string, revision int64) error {
	if revision < 0 {
		return fmt.Errorf("applied config revision cannot be negative")
	}

	return withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		var currentRevision int64
		err := tx.QueryRowContext(ctx, `
			SELECT config_revision
			FROM agents
			WHERE id = ?
		`, agentID).Scan(&currentRevision)
		if err != nil {
			return wrapNotFound("lock agent for applied revision", err)
		}

		if revision <= currentRevision {
			return nil
		}

		if revision > 0 {
			var exists bool
			err = tx.QueryRowContext(ctx, `
				SELECT EXISTS (
					SELECT 1
					FROM agent_configs
					WHERE agent_id = ? AND revision = ?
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

		_, err = tx.ExecContext(ctx, `
			UPDATE agents
			SET config_revision = ?,
			    updated_at = ?
			WHERE id = ?
		`, revision, formatTime(time.Now()), agentID)
		if err != nil {
			return fmt.Errorf("update applied config revision: %w", err)
		}

		return nil
	})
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
		rows *sql.Rows
		err  error
	)
	if hasCursor {
		rows, err = r.db.QueryContext(ctx, `
			SELECT agent_id, revision, config, created_at, updated_at
			FROM agent_configs
			WHERE agent_id = ? AND revision < ?
			ORDER BY revision DESC
			LIMIT ?
		`, agentID, cursorRev, limit+1)
	} else {
		rows, err = r.db.QueryContext(ctx, `
			SELECT agent_id, revision, config, created_at, updated_at
			FROM agent_configs
			WHERE agent_id = ?
			ORDER BY revision DESC
			LIMIT ?
		`, agentID, limit+1)
	}
	if err != nil {
		return agent.ListConfigRevisionsResult{}, fmt.Errorf("list agent config revisions: %w", err)
	}
	defer rows.Close()

	items := make([]agent.AgentConfig, 0, limit)
	for rows.Next() {
		var (
			cfg        agent.AgentConfig
			configRaw  string
			createdRaw string
			updatedRaw string
		)
		if err := rows.Scan(&cfg.AgentID, &cfg.Revision, &configRaw, &createdRaw, &updatedRaw); err != nil {
			return agent.ListConfigRevisionsResult{}, fmt.Errorf("scan agent config revision: %w", err)
		}
		cfg.Config = json.RawMessage(configRaw)
		if cfg.CreatedAt, err = parseTime(createdRaw); err != nil {
			return agent.ListConfigRevisionsResult{}, fmt.Errorf("parse agent config created_at: %w", err)
		}
		if cfg.UpdatedAt, err = parseTime(updatedRaw); err != nil {
			return agent.ListConfigRevisionsResult{}, fmt.Errorf("parse agent config updated_at: %w", err)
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
