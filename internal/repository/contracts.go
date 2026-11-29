package repository

import (
	"context"
	"encoding/json"
	"time"
)

type AgentStatus string

const (
	AgentStatusActive   AgentStatus = "ACTIVE"
	AgentStatusDisabled AgentStatus = "DISABLED"
)

type UploadState string

const (
	UploadStateUploading UploadState = "UPLOADING"
	UploadStateStaged    UploadState = "STAGED"
	UploadStateCommitted UploadState = "COMMITTED"
	UploadStateRejected  UploadState = "REJECTED"
	UploadStateExpired   UploadState = "EXPIRED"
)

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

type AgentConfig struct {
	ID        string
	AgentID   string
	Revision  int64
	Config    json.RawMessage
	CreatedAt time.Time
	UpdatedAt time.Time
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

type UploadSession struct {
	ID                    string
	AgentID               string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64
	ExpectedSize          int64
	ExpectedSHA256        []byte
	SourceMTimeNs         int64
	SourceCTimeNs         int64
	DurableOffset         int64
	State                 UploadState
	StagingKey            string
	RetryCount            int
	NextRetryAt           time.Time
	LastAttemptAt         time.Time
	LastErrorCode         *string
	LastErrorMessage      *string
	ExpiresAt             time.Time
	CreatedAt             time.Time
	UpdatedAt             time.Time
}

type ContentObject struct {
	ContentSha256 []byte
	SizeBytes     int64
	ObjectKey     string
	CreatedAt     time.Time
}

type IngestedVersion struct {
	ID                    string
	SessionID             string
	SourceID              string
	AgentID               string
	RelativePath          string
	ObservationGeneration int64
	ContentSHA256         []byte
	SizeBytes             int64
	CommittedAt           time.Time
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

type CreateSourceParams struct {
	ID              string
	AgentID         string
	Name            string
	RootPathLabel   string
	ScanIntervalSec int32
	MaxFileBytes    int64
}

type CreateUploadSessionParams struct {
	ID                    string
	AgentID               string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64
	ExpectedSize          int64
	ExpectedSHA256        []byte
	SourceMTimeNs         int64
	SourceCTimeNs         int64
	StagingKey            string
	ExpiresAt             time.Time
}

type AdvanceUploadOffsetParams struct {
	SessionID      string
	ExpectedOffset int64
	NewOffset      int64
}

type CommitVersionParams struct {
	ID                    string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64
	ContentSHA256         []byte
	SizeBytes             int64
	ObjectKey             string
}

type AgentRepository interface {
	Create(ctx context.Context, params CreateAgentParams, credentialHash []byte) error
	GetByID(ctx context.Context, id string) (Agent, error)
	GetByCredentialHash(ctx context.Context, hash []byte) (Agent, error)
	RotateCredential(ctx context.Context, params RotateAgentCredentialParams) error
	UpdateLastSeen(ctx context.Context, id string, at time.Time) error
	SetStatus(ctx context.Context, id string, status AgentStatus) error
}


type AgentConfigRepository interface {
	GetApplied(ctx context.Context, agentID string) (AgentConfig, error)
	GetLatest(ctx context.Context, agentID string) (AgentConfig, error)
	GetRevision(ctx context.Context, agentID string, revision int64) (AgentConfig, error)
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (AgentConfig, error)
	UpdateAppliedRevision(ctx context.Context, agentID string, revision int64) error
}


type SourceRepository interface {
	Create(ctx context.Context, params CreateSourceParams) error
	GetByID(ctx context.Context, id string) (Source, error)
	ListByAgent(ctx context.Context, agentID string) ([]Source, error)
	SetEnabled(ctx context.Context, id string, enabled bool) error
}

type UploadSessionRepository interface {
	CreateOrGet(ctx context.Context, params CreateUploadSessionParams) (UploadSession, error)
	GetByID(ctx context.Context, id string) (UploadSession, error)
	AdvanceDurableOffset(ctx context.Context, params AdvanceUploadOffsetParams) error
	SetState(ctx context.Context, id string, from, to UploadState) error
	SetFailure(ctx context.Context, id string, code, reason string) error
}

type ContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ContentObject, error)
}

type IngestedVersionRepository interface {
	Commit(ctx context.Context, params CommitVersionParams) error
	GetLatest(ctx context.Context, sourceID, relativePath string) (IngestedVersion, error)
	ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]IngestedVersion, error)
}
