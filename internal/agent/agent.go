package agent

import (
	"context"
	"errors"
	"time"
)

var (
	ErrInvalidCredential = errors.New("invalid credential")
	ErrUnauthenticated   = errors.New("unauthenticated")
	ErrAgentDisabled     = errors.New("agent disabled")
	ErrAgentExpired      = errors.New("credential expired disabled")
	ErrPrincipalNotFound = errors.New("authenticated principal not found")
	ErrNotFound          = errors.New("not found")
)

type AgentStatus string

const (
	AgentStatusActive   AgentStatus = "ACTIVE"
	AgentStatusDisabled AgentStatus = "DISABLED"
)

type IssuedAgent struct {
	ID                  string
	Name                string
	Status              AgentStatus
	CredentialText      string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
}

type CreateAgentParams struct {
	ID                  string
	Name                string
	CredentialExpiresAt time.Time
}

type RotateAgentCredentialParams struct {
	ID                  string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
}

type Agent struct {
	ID                  string
	Name                string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
	Status              AgentStatus
	ConfigRevision      int64
	LastSeenAt          *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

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

type AgentRepository interface {
	Create(ctx context.Context, params CreateAgentParams, credentialHash []byte) (Agent, error)
	GetByID(ctx context.Context, id string) (Agent, error)
	GetByCredentialHash(ctx context.Context, hash []byte) (Agent, error)
	RotateCredential(ctx context.Context, params RotateAgentCredentialParams) error
	UpdateLastSeen(ctx context.Context, id string, at time.Time) error
	SetStatus(ctx context.Context, id string, status AgentStatus) error
}
