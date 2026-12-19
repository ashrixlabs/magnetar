package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	agentSvc "github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type AgentRepo struct {
	db *pgxpool.Pool
}

func NewAgentRepo(db *pgxpool.Pool) *AgentRepo {
	return &AgentRepo{db: db}
}

func (r *AgentRepo) Create(ctx context.Context, params agentSvc.CreateAgentParams, credentialHash []byte) (agentSvc.Agent, error) {
	const query = `
		INSERT INTO agents (
			id, name, credential_hash, credential_expires_at
		)
		VALUES ($1, $2, $3, $4)
		RETURNING
			id, name, credential_hash, credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
	`
	created, err := r.get(
		ctx,
		query,
		params.ID,
		params.Name,
		credentialHash,
		params.CredentialExpiresAt,
	)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("create agent: %w", err)
	}

	return created, nil
}

func (r *AgentRepo) GetByID(ctx context.Context, id string) (agentSvc.Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash,credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE id = $1
	`

	return r.get(ctx, query, id)
}

func (r *AgentRepo) GetByCredentialHash(ctx context.Context, hash []byte) (agentSvc.Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash, credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE credential_hash = $1
	`
	return r.get(ctx, query, hash)
}

func (r *AgentRepo) get(ctx context.Context, query string, args ...any) (agentSvc.Agent, error) {
	var agent agentSvc.Agent
	var status string
	var lastSeen sql.NullTime

	err := r.db.QueryRow(ctx, query, args...).Scan(
		&agent.ID,
		&agent.Name,
		&agent.CredentialHash,
		&agent.CredentialExpiresAt,
		&status,
		&agent.ConfigRevision,
		&lastSeen,
		&agent.CreatedAt,
		&agent.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return agentSvc.Agent{}, repository.ErrNotFound
	}
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("get agent: %w", err)
	}

	agent.Status = agentSvc.AgentStatus(status)
	if lastSeen.Valid {
		agent.LastSeenAt = &lastSeen.Time
	}

	return agent, nil
}

func (r *AgentRepo) UpdateLastSeen(ctx context.Context, id string, at time.Time) error {
	result, err := r.db.Exec(ctx, `
		UPDATE agents
		SET last_seen_at = $2, updated_at = NOW()
		WHERE id = $1 AND status = 'ACTIVE'
	`, id, at)
	if err != nil {
		return fmt.Errorf("update agent last seen: %w", err)
	}

	return affectedOne(result, "update agent last seen")
}

func (r *AgentRepo) SetStatus(ctx context.Context, id string, status agentSvc.AgentStatus) error {
	if status != agentSvc.AgentStatusActive && status != agentSvc.AgentStatusDisabled {
		return fmt.Errorf("invalid agent status %q", status)
	}

	result, err := r.db.Exec(ctx, `
		UPDATE agents
		SET status = $2, updated_at = NOW()
		WHERE id = $1
	`, id, status)

	if err != nil {
		return fmt.Errorf("set agent status: %w", err)
	}

	return affectedOne(result, "set agent status")
}

func (r *AgentRepo) RotateCredential(ctx context.Context, params agentSvc.RotateAgentCredentialParams) error {

	result, err := r.db.Exec(ctx, `
		UPDATE agents
		SET credential_hash = $2, credential_expires_at = $3, updated_at = NOW()
		WHERE id = $1 AND status = 'ACTIVE'
	`, params.ID, params.CredentialHash, params.CredentialExpiresAt)

	if err != nil {
		return fmt.Errorf("rotate agent credential: %w", err)
	}

	return affectedOne(result, "rotate agent credential")
}

func (r *AgentRepo) List(ctx context.Context, filter agentSvc.ListAgentsFilter) (agentSvc.ListAgentsResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		cursorTime time.Time
		cursorID   string
		hasCursor  bool
	)
	if filter.Cursor != "" {
		var err error
		cursorTime, cursorID, err = repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return agentSvc.ListAgentsResult{}, err
		}
		hasCursor = true
	}

	var (
		rows pgx.Rows
		err  error
	)
	if hasCursor {
		rows, err = r.db.Query(ctx, `
			SELECT
				id, name, credential_hash, credential_expires_at, status,
				config_revision, last_seen_at, created_at, updated_at
			FROM agents
			WHERE (created_at, id) > ($1, $2::uuid)
			ORDER BY created_at ASC, id ASC
			LIMIT $3
		`, cursorTime, cursorID, limit+1)
	} else {
		rows, err = r.db.Query(ctx, `
			SELECT
				id, name, credential_hash, credential_expires_at, status,
				config_revision, last_seen_at, created_at, updated_at
			FROM agents
			ORDER BY created_at ASC, id ASC
			LIMIT $1
		`, limit+1)
	}
	if err != nil {
		return agentSvc.ListAgentsResult{}, fmt.Errorf("list agents: %w", err)
	}
	defer rows.Close()

	items := make([]agentSvc.Agent, 0, limit)
	for rows.Next() {
		var a agentSvc.Agent
		var status string
		var lastSeen sql.NullTime
		if err := rows.Scan(
			&a.ID,
			&a.Name,
			&a.CredentialHash,
			&a.CredentialExpiresAt,
			&status,
			&a.ConfigRevision,
			&lastSeen,
			&a.CreatedAt,
			&a.UpdatedAt,
		); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("scan agent: %w", err)
		}
		a.Status = agentSvc.AgentStatus(status)
		if lastSeen.Valid {
			a.LastSeenAt = &lastSeen.Time
		}
		items = append(items, a)
	}
	if err := rows.Err(); err != nil {
		return agentSvc.ListAgentsResult{}, fmt.Errorf("iterate agents: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		nextCursor = repository.EncodeTimeIDCursor(last.CreatedAt, last.ID)
	}

	return agentSvc.ListAgentsResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
