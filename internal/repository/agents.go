package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type AgentRepo struct {
	db *pgxpool.Pool
}

func (r *AgentRepo) Create(ctx context.Context, params CreateAgentParams, credentialHash []byte) error {
	const query = `
		INSERT INTO agents (
			id, name, credential_hash, credential_expires_at
		)
		VALUES ($1, $2, $3, $4)
	`
	_, err := r.db.Exec(
		ctx,
		query,
		params.ID,
		params.Name,
		credentialHash,
		params.CredentialExpiresAt,
	)
	if err != nil {
		return fmt.Errorf("create agent: %w", err)
	}

	return nil
}

func (r *AgentRepo) GetByID(ctx context.Context, id string) (Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash,credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE id = $1
	`

	return r.get(ctx, query, id)
}

func (r *AgentRepo) GetByCredentialHash(ctx context.Context, hash []byte) (Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash, credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE credential_hash = $1
	`
	return r.get(ctx, query, hash)
}

func (r *AgentRepo) get(ctx context.Context, query string, args ...any) (Agent, error) {
	var agent Agent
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
		return Agent{}, ErrNotFound
	}
	if err != nil {
		return Agent{}, fmt.Errorf("get agent: %w", err)
	}

	agent.Status = AgentStatus(status)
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

func (r *AgentRepo) SetStatus(ctx context.Context, id string, status AgentStatus) error {
	if status != AgentStatusActive && status != AgentStatusDisabled {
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

func (r *AgentRepo) RotateCredential(ctx context.Context, params RotateAgentCredentialParams) error {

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

var _ AgentRepository = (*AgentRepo)(nil)
