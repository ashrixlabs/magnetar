package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	agentSvc "github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type AgentRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func NewAgentRepo(db *sql.DB) *AgentRepo {
	return &AgentRepo{db: db}
}

func (r *AgentRepo) Create(ctx context.Context, params agentSvc.CreateAgentParams, credentialHash []byte) (agentSvc.Agent, error) {
	now := formatTime(time.Now())

	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	created, err := r.get(
		ctx,
		`
			INSERT INTO agents (
				id, name, credential_hash, credential_expires_at, created_at, updated_at
			)
			VALUES (?, ?, ?, ?, ?, ?)
			RETURNING
				id, name, credential_hash, credential_expires_at, status,
				config_revision, last_seen_at, created_at, updated_at
		`,
		params.ID,
		params.Name,
		credentialHash,
		formatTime(params.CredentialExpiresAt),
		now,
		now,
	)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("create agent: %w", err)
	}

	return created, nil
}

func (r *AgentRepo) GetByID(ctx context.Context, id string) (agentSvc.Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash, credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE id = ?
	`
	return r.get(ctx, query, id)
}

func (r *AgentRepo) GetByCredentialHash(ctx context.Context, hash []byte) (agentSvc.Agent, error) {
	const query = `
		SELECT
			id, name, credential_hash, credential_expires_at, status,
			config_revision, last_seen_at, created_at, updated_at
		FROM agents
		WHERE credential_hash = ?
	`
	return r.get(ctx, query, hash)
}

func (r *AgentRepo) get(ctx context.Context, query string, args ...any) (agentSvc.Agent, error) {
	var agent agentSvc.Agent
	var status string
	var expiresRaw sql.NullString
	var lastSeenRaw sql.NullString
	var createdRaw string
	var updatedRaw string

	err := r.db.QueryRowContext(ctx, query, args...).Scan(
		&agent.ID,
		&agent.Name,
		&agent.CredentialHash,
		&expiresRaw,
		&status,
		&agent.ConfigRevision,
		&lastSeenRaw,
		&createdRaw,
		&updatedRaw,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return agentSvc.Agent{}, repository.ErrNotFound
	}
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("get agent: %w", err)
	}

	agent.Status = agentSvc.AgentStatus(status)
	agent.CredentialHash = append([]byte(nil), agent.CredentialHash...)

	expiresAt, err := parseNullTime(expiresRaw)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("parse agent credential expiry: %w", err)
	}
	if expiresAt != nil {
		agent.CredentialExpiresAt = *expiresAt
	}

	lastSeenAt, err := parseNullTime(lastSeenRaw)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("parse agent last seen: %w", err)
	}
	agent.LastSeenAt = lastSeenAt

	agent.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("parse agent created_at: %w", err)
	}

	agent.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return agentSvc.Agent{}, fmt.Errorf("parse agent updated_at: %w", err)
	}

	return agent, nil
}

func (r *AgentRepo) UpdateLastSeen(ctx context.Context, id string, at time.Time) error {
	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	result, err := r.db.ExecContext(ctx, `
		UPDATE agents
		SET last_seen_at = ?, updated_at = ?
		WHERE id = ? AND status = 'ACTIVE'
	`, formatTime(at), formatTime(time.Now()), id)
	if err != nil {
		return fmt.Errorf("update agent last seen: %w", err)
	}

	return affectedOne(result, "update agent last seen")
}

func (r *AgentRepo) SetStatus(ctx context.Context, id string, status agentSvc.AgentStatus) error {
	if status != agentSvc.AgentStatusActive && status != agentSvc.AgentStatusDisabled {
		return fmt.Errorf("invalid agent status %q", status)
	}

	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	result, err := r.db.ExecContext(ctx, `
		UPDATE agents
		SET status = ?, updated_at = ?
		WHERE id = ?
	`, string(status), formatTime(time.Now()), id)
	if err != nil {
		return fmt.Errorf("set agent status: %w", err)
	}

	return affectedOne(result, "set agent status")
}

func (r *AgentRepo) RotateCredential(ctx context.Context, params agentSvc.RotateAgentCredentialParams) error {
	if r.writeMu != nil {
		r.writeMu.Lock()
		defer r.writeMu.Unlock()
	}

	result, err := r.db.ExecContext(ctx, `
		UPDATE agents
		SET credential_hash = ?, credential_expires_at = ?, updated_at = ?
		WHERE id = ? AND status = 'ACTIVE'
	`, params.CredentialHash, formatTime(params.CredentialExpiresAt), formatTime(time.Now()), params.ID)
	if err != nil {
		return fmt.Errorf("rotate agent credential: %w", err)
	}

	return affectedOne(result, "rotate agent credential")
}

func (r *AgentRepo) List(ctx context.Context, filter agentSvc.ListAgentsFilter) (agentSvc.ListAgentsResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		cursorTime string
		cursorID   string
		hasCursor  bool
	)
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return agentSvc.ListAgentsResult{}, err
		}
		cursorTime = formatTime(t)
		cursorID = id
		hasCursor = true
	}

	var (
		rows *sql.Rows
		err  error
	)
	if hasCursor {
		rows, err = r.db.QueryContext(ctx, `
			SELECT
				id, name, credential_hash, credential_expires_at, status,
				config_revision, last_seen_at, created_at, updated_at
			FROM agents
			WHERE (created_at > ?) OR (created_at = ? AND id > ?)
			ORDER BY created_at ASC, id ASC
			LIMIT ?
		`, cursorTime, cursorTime, cursorID, limit+1)
	} else {
		rows, err = r.db.QueryContext(ctx, `
			SELECT
				id, name, credential_hash, credential_expires_at, status,
				config_revision, last_seen_at, created_at, updated_at
			FROM agents
			ORDER BY created_at ASC, id ASC
			LIMIT ?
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
		var expiresRaw, lastSeenRaw sql.NullString
		var createdRaw, updatedRaw string
		if err := rows.Scan(
			&a.ID,
			&a.Name,
			&a.CredentialHash,
			&expiresRaw,
			&status,
			&a.ConfigRevision,
			&lastSeenRaw,
			&createdRaw,
			&updatedRaw,
		); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("scan agent: %w", err)
		}
		a.Status = agentSvc.AgentStatus(status)
		if exp, err := parseNullTime(expiresRaw); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("parse agent expires_at: %w", err)
		} else if exp != nil {
			a.CredentialExpiresAt = *exp
		}
		if lastSeen, err := parseNullTime(lastSeenRaw); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("parse agent last_seen_at: %w", err)
		} else if lastSeen != nil {
			a.LastSeenAt = lastSeen
		}
		if a.CreatedAt, err = parseTime(createdRaw); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("parse agent created_at: %w", err)
		}
		if a.UpdatedAt, err = parseTime(updatedRaw); err != nil {
			return agentSvc.ListAgentsResult{}, fmt.Errorf("parse agent updated_at: %w", err)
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
