package factory

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/background/cleanup"

	// "github.com/ashrixlabs/magnetar/internal/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/management"
)

// AgentRepository defines persistence operations for registered edge agents.
type AgentRepository interface {
	Create(ctx context.Context, params agent.CreateAgentParams, credentialHash []byte) (agent.Agent, error)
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
	Create(ctx context.Context, params agent.CreateSourceParams) error
	GetByID(ctx context.Context, id string) (agent.Source, error)
	ListByAgent(ctx context.Context, agentID string) ([]agent.Source, error)
	ToggleEnabled(ctx context.Context, id string, enabled bool) error
}

// UploadSessionRepository defines persistence operations for resumable file upload sessions.
type UploadSessionRepository interface {
	InitUpload(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error)
	GetForUpload(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error)
	AdvanceOffset(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error

	MarkStaged(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error
	MarkRejected(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error

	ListActiveUploadForRecovery(ctx context.Context) ([]ingestion.RecoverableUpload, error)

	// ResetOffsetForRecovery resets durable_offset to zero only if the
	// session is still UPLOADING and its offset still equals expectedOffset.
	ResetOffsetForRecovery(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error

	// ListStaged returns STAGED sessions due for promotion (next_retry_at unset or <= now).
	ListStaged(ctx context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error)

	// RecordPromotionFailure stores a failed promotion attempt: transient failures
	// schedule a retry; permanent failures move STAGED -> REJECTED.
	// A session that is no longer STAGED is left unchanged (returns nil).
	RecordPromotionFailure(ctx context.Context, params ingestion.RecordPromotionFailureParams, now time.Time) error

	ExpireUploads(ctx context.Context, now time.Time, limit int) (int, error)

	ListStagingCleanupCandidates(ctx context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error)

	MarkStagingDeleted(ctx context.Context, sessionID string, expectedState ingestion.UploadState, now time.Time) error
}

// ContentObjectRepository defines lookup operations for deduplicated content objects.
type ContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error)
	ListAfter(ctx context.Context, afterSHA256 []byte, limit int) ([]ingestion.ContentObject, error)
}

// IngestedVersionRepository defines ledger operations for committed file versions.
type IngestedVersionRepository interface {
	Commit(ctx context.Context, params ingestion.CommitVersionParams) error
	GetLatest(ctx context.Context, sourceID, relativePath string) (ingestion.IngestedVersion, error)
	ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]ingestion.IngestedVersion, error)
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
