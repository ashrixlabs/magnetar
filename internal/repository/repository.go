package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_recovery"
	"github.com/ashrixlabs/magnetar/internal/management"
)

var (
	ErrNotFound               = errors.New("repository record not found")
	ErrConflict               = errors.New("repository conflict")
	ErrInvalidConfig          = errors.New("invalid agent config")
	ErrRevisionNotPublished   = errors.New("configuration revision has not been published")
	ErrConfigRevisionOverflow = errors.New("configuration revision overflow")
)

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

type ContentObject struct {
	ContentSha256 []byte
	SizeBytes     int64
	ObjectKey     string
	CreatedAt     time.Time
}

// AgentRepository defines persistence operations for registered edge agents.
type AgentRepository interface {
	Create(ctx context.Context, params agent.CreateAgentParams, credentialHash []byte) error
	GetByID(ctx context.Context, id string) (agent.Agent, error)
	GetByCredentialHash(ctx context.Context, hash []byte) (agent.Agent, error)
	RotateCredential(ctx context.Context, params agent.RotateAgentCredentialParams) error
	UpdateLastSeen(ctx context.Context, id string, at time.Time) error
	SetStatus(ctx context.Context, id string, status agent.AgentStatus) error
}

// AgentConfigRepository defines persistence operations for versioned agent configurations.
type AgentConfigRepository interface {
	GetApplied(ctx context.Context, agentID string) (management.AgentConfig, error)
	GetLatest(ctx context.Context, agentID string) (management.AgentConfig, error)
	GetRevision(ctx context.Context, agentID string, revision int64) (management.AgentConfig, error)
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (management.AgentConfig, error)
	UpdateAppliedRevision(ctx context.Context, agentID string, appliedRevision int64) error
}

// SourceRepository defines persistence operations for configured agent file sources.
type SourceRepository interface {
	Create(ctx context.Context, params CreateSourceParams) error
	GetByID(ctx context.Context, id string) (Source, error)
	ListByAgent(ctx context.Context, agentID string) ([]Source, error)
	ToggleEnabled(ctx context.Context, id string, enabled bool) error
}

// UploadSessionRepository defines persistence operations for resumable file upload sessions.
type UploadSessionRepository interface {
	InitUpload(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error)
	GetForUpload(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error)
	AdvanceOffset(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error

	MarkStaged(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error
	MarkRejected(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error
	
	ListForRecovery(ctx context.Context) ([]upload_recovery.RecoverableUpload, error)

	// ResetOffsetForRecovery resets durable_offset to zero only if the
	// session is still UPLOADING and its offset still equals expectedOffset.
	ResetOffsetForRecovery(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error

	ListStaged(ctx context.Context,limit int) ([]ingestion.UploadSession, error)
}

// ContentObjectRepository defines lookup operations for deduplicated content objects.
type ContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ContentObject, error)
}

// IngestedVersionRepository defines ledger operations for committed file versions.
type IngestedVersionRepository interface {
	Commit(ctx context.Context, params ingestion.CommitVersionParams) error
	GetLatest(ctx context.Context, sourceID, relativePath string) (ingestion.IngestedVersion, error)
	ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]ingestion.IngestedVersion, error)
}

// Repositories aggregates all repository interfaces required by server services.
type Repositories struct {
	Agents         AgentRepository
	AgentConfigs   AgentConfigRepository
	Sources        SourceRepository
	UploadSessions UploadSessionRepository
	ContentObjects ContentObjectRepository
	Versions       IngestedVersionRepository
}

// Validate checks that all repository interfaces are wired.
func (r *Repositories) Validate() error {
	if r == nil {
		return errors.New("repositories cannot be nil")
	}
	if r.Agents == nil {
		return errors.New("agents repository cannot be nil")
	}
	if r.AgentConfigs == nil {
		return errors.New("agent configs repository cannot be nil")
	}
	if r.Sources == nil {
		return errors.New("sources repository cannot be nil")
	}
	if r.UploadSessions == nil {
		return errors.New("upload sessions repository cannot be nil")
	}
	if r.ContentObjects == nil {
		return errors.New("content objects repository cannot be nil")
	}
	if r.Versions == nil {
		return errors.New("versions repository cannot be nil")
	}
	return nil
}

// ValidateAgentConfig verifies that an agent configuration payload is a non-empty JSON object.
func ValidateAgentConfig(config json.RawMessage) error {
	if len(config) == 0 {
		return fmt.Errorf("%w: config is empty", ErrInvalidConfig)
	}

	if !json.Valid(config) {
		return fmt.Errorf("%w: invalid agent configuration JSON", ErrInvalidConfig)
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(config, &object); err != nil || object == nil {
		return fmt.Errorf("%w: agent configuration must be a JSON object", ErrInvalidConfig)
	}

	return nil
}

// Ensure repository interfaces satisfy service-layer contracts.
var (
	_ agent.AgentRepository               = (AgentRepository)(nil)
	_ management.AgentRepository          = (AgentRepository)(nil)
	_ management.AgentConfigRepository    = (AgentConfigRepository)(nil)
	_ ingestion.UploadRepository          = (UploadSessionRepository)(nil)
	_ ingestion.IngestedVersionRepository = (IngestedVersionRepository)(nil)
)
