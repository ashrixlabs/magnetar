package testutil

import (
	"context"
	"encoding/json"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
)

// DecoratedRepositories wraps real repository implementations with per-method
// function hooks for deterministic error injection while preserving the
// factory.Repositories contract.
type DecoratedRepositories struct {
	Agents         *AgentRepositoryDecorator
	AgentConfigs   *AgentConfigRepositoryDecorator
	Sources        *SourceRepositoryDecorator
	UploadSessions *UploadSessionRepositoryDecorator
	ContentObjects *ContentObjectRepositoryDecorator
	Versions       *IngestedVersionRepositoryDecorator
}

// NewDecoratedRepositories wraps every repository in base with a decorator
// that delegates to the underlying implementation unless overridden.
func NewDecoratedRepositories(base *factory.Repositories) *DecoratedRepositories {
	if base == nil {
		return &DecoratedRepositories{
			Agents:         &AgentRepositoryDecorator{},
			AgentConfigs:   &AgentConfigRepositoryDecorator{},
			Sources:        &SourceRepositoryDecorator{},
			UploadSessions: &UploadSessionRepositoryDecorator{},
			ContentObjects: &ContentObjectRepositoryDecorator{},
			Versions:       &IngestedVersionRepositoryDecorator{},
		}
	}

	return &DecoratedRepositories{
		Agents:         &AgentRepositoryDecorator{AgentRepository: base.Agents},
		AgentConfigs:   &AgentConfigRepositoryDecorator{AgentConfigRepository: base.AgentConfigs},
		Sources:        &SourceRepositoryDecorator{SourceRepository: base.Sources},
		UploadSessions: &UploadSessionRepositoryDecorator{UploadSessionRepository: base.UploadSessions},
		ContentObjects: &ContentObjectRepositoryDecorator{ContentObjectRepository: base.ContentObjects},
		Versions:       &IngestedVersionRepositoryDecorator{IngestedVersionRepository: base.Versions},
	}
}

// Repositories returns a *factory.Repositories view backed by the decorators.
func (d *DecoratedRepositories) Repositories() *factory.Repositories {
	return &factory.Repositories{
		Agents:         d.Agents,
		AgentConfigs:   d.AgentConfigs,
		Sources:        d.Sources,
		UploadSessions: d.UploadSessions,
		ContentObjects: d.ContentObjects,
		Versions:       d.Versions,
	}
}

// AgentRepositoryDecorator overrides selected AgentRepository operations and
// delegates everything else to the underlying repository.
type AgentRepositoryDecorator struct {
	factory.AgentRepository

	CreateFn              func(ctx context.Context, params agent.CreateAgentParams, credentialHash []byte) (agent.Agent, error)
	GetByIDFn             func(ctx context.Context, id string) (agent.Agent, error)
	GetByCredentialHashFn func(ctx context.Context, hash []byte) (agent.Agent, error)
	RotateCredentialFn    func(ctx context.Context, params agent.RotateAgentCredentialParams) error
	UpdateLastSeenFn      func(ctx context.Context, id string, at time.Time) error
	SetStatusFn           func(ctx context.Context, id string, status agent.AgentStatus) error
}

func (d *AgentRepositoryDecorator) Create(ctx context.Context, params agent.CreateAgentParams, credentialHash []byte) (agent.Agent, error) {
	if d.CreateFn != nil {
		return d.CreateFn(ctx, params, credentialHash)
	}
	return d.AgentRepository.Create(ctx, params, credentialHash)
}

func (d *AgentRepositoryDecorator) GetByID(ctx context.Context, id string) (agent.Agent, error) {
	if d.GetByIDFn != nil {
		return d.GetByIDFn(ctx, id)
	}
	return d.AgentRepository.GetByID(ctx, id)
}

func (d *AgentRepositoryDecorator) GetByCredentialHash(ctx context.Context, hash []byte) (agent.Agent, error) {
	if d.GetByCredentialHashFn != nil {
		return d.GetByCredentialHashFn(ctx, hash)
	}
	return d.AgentRepository.GetByCredentialHash(ctx, hash)
}

func (d *AgentRepositoryDecorator) RotateCredential(ctx context.Context, params agent.RotateAgentCredentialParams) error {
	if d.RotateCredentialFn != nil {
		return d.RotateCredentialFn(ctx, params)
	}
	return d.AgentRepository.RotateCredential(ctx, params)
}

func (d *AgentRepositoryDecorator) UpdateLastSeen(ctx context.Context, id string, at time.Time) error {
	if d.UpdateLastSeenFn != nil {
		return d.UpdateLastSeenFn(ctx, id, at)
	}
	return d.AgentRepository.UpdateLastSeen(ctx, id, at)
}

func (d *AgentRepositoryDecorator) SetStatus(ctx context.Context, id string, status agent.AgentStatus) error {
	if d.SetStatusFn != nil {
		return d.SetStatusFn(ctx, id, status)
	}
	return d.AgentRepository.SetStatus(ctx, id, status)
}

// AgentConfigRepositoryDecorator overrides selected AgentConfigRepository
// operations and delegates everything else to the underlying repository.
type AgentConfigRepositoryDecorator struct {
	factory.AgentConfigRepository

	GetAppliedFn            func(ctx context.Context, agentID string) (management.AgentConfig, error)
	GetLatestFn             func(ctx context.Context, agentID string) (management.AgentConfig, error)
	GetRevisionFn           func(ctx context.Context, agentID string, revision int64) (management.AgentConfig, error)
	CreateRevisionFn        func(ctx context.Context, agentID string, config json.RawMessage) (management.AgentConfig, error)
	UpdateAppliedRevisionFn func(ctx context.Context, agentID string, appliedRevision int64) error
}

func (d *AgentConfigRepositoryDecorator) GetApplied(ctx context.Context, agentID string) (management.AgentConfig, error) {
	if d.GetAppliedFn != nil {
		return d.GetAppliedFn(ctx, agentID)
	}
	return d.AgentConfigRepository.GetApplied(ctx, agentID)
}

func (d *AgentConfigRepositoryDecorator) GetLatest(ctx context.Context, agentID string) (management.AgentConfig, error) {
	if d.GetLatestFn != nil {
		return d.GetLatestFn(ctx, agentID)
	}
	return d.AgentConfigRepository.GetLatest(ctx, agentID)
}

func (d *AgentConfigRepositoryDecorator) GetRevision(ctx context.Context, agentID string, revision int64) (management.AgentConfig, error) {
	if d.GetRevisionFn != nil {
		return d.GetRevisionFn(ctx, agentID, revision)
	}
	return d.AgentConfigRepository.GetRevision(ctx, agentID, revision)
}

func (d *AgentConfigRepositoryDecorator) CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (management.AgentConfig, error) {
	if d.CreateRevisionFn != nil {
		return d.CreateRevisionFn(ctx, agentID, config)
	}
	return d.AgentConfigRepository.CreateRevision(ctx, agentID, config)
}

func (d *AgentConfigRepositoryDecorator) UpdateAppliedRevision(ctx context.Context, agentID string, appliedRevision int64) error {
	if d.UpdateAppliedRevisionFn != nil {
		return d.UpdateAppliedRevisionFn(ctx, agentID, appliedRevision)
	}
	return d.AgentConfigRepository.UpdateAppliedRevision(ctx, agentID, appliedRevision)
}

// SourceRepositoryDecorator overrides selected SourceRepository operations and
// delegates everything else to the underlying repository.
type SourceRepositoryDecorator struct {
	factory.SourceRepository

	CreateFn        func(ctx context.Context, params agent.CreateSourceParams) error
	GetByIDFn       func(ctx context.Context, id string) (agent.Source, error)
	ListByAgentFn   func(ctx context.Context, agentID string) ([]agent.Source, error)
	ToggleEnabledFn func(ctx context.Context, id string, enabled bool) error
}

func (d *SourceRepositoryDecorator) Create(ctx context.Context, params agent.CreateSourceParams) error {
	if d.CreateFn != nil {
		return d.CreateFn(ctx, params)
	}
	return d.SourceRepository.Create(ctx, params)
}

func (d *SourceRepositoryDecorator) GetByID(ctx context.Context, id string) (agent.Source, error) {
	if d.GetByIDFn != nil {
		return d.GetByIDFn(ctx, id)
	}
	return d.SourceRepository.GetByID(ctx, id)
}

func (d *SourceRepositoryDecorator) ListByAgent(ctx context.Context, agentID string) ([]agent.Source, error) {
	if d.ListByAgentFn != nil {
		return d.ListByAgentFn(ctx, agentID)
	}
	return d.SourceRepository.ListByAgent(ctx, agentID)
}

func (d *SourceRepositoryDecorator) ToggleEnabled(ctx context.Context, id string, enabled bool) error {
	if d.ToggleEnabledFn != nil {
		return d.ToggleEnabledFn(ctx, id, enabled)
	}
	return d.SourceRepository.ToggleEnabled(ctx, id, enabled)
}

// UploadSessionRepositoryDecorator overrides selected UploadSessionRepository
// operations and delegates everything else to the underlying repository.
type UploadSessionRepositoryDecorator struct {
	factory.UploadSessionRepository

	InitUploadFn                   func(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error)
	GetForUploadFn                 func(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error)
	AdvanceOffsetFn                func(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error
	MarkStagedFn                   func(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error
	MarkRejectedFn                 func(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error
	ListActiveUploadForRecoveryFn  func(ctx context.Context) ([]ingestion.RecoverableUpload, error)
	ResetOffsetForRecoveryFn       func(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error
	ListStagedFn                   func(ctx context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error)
	RecordPromotionFailureFn       func(ctx context.Context, params ingestion.RecordPromotionFailureParams, now time.Time) error
	ExpireUploadsFn                func(ctx context.Context, now time.Time, limit int) (int, error)
	ListStagingCleanupCandidatesFn func(ctx context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error)
	MarkStagingDeletedFn           func(ctx context.Context, sessionID string, expectedState ingestion.UploadState, now time.Time) error
}

func (d *UploadSessionRepositoryDecorator) InitUpload(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error) {
	if d.InitUploadFn != nil {
		return d.InitUploadFn(ctx, req, now, sessionTTL)
	}
	return d.UploadSessionRepository.InitUpload(ctx, req, now, sessionTTL)
}

func (d *UploadSessionRepositoryDecorator) GetForUpload(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error) {
	if d.GetForUploadFn != nil {
		return d.GetForUploadFn(ctx, params)
	}
	return d.UploadSessionRepository.GetForUpload(ctx, params)
}

func (d *UploadSessionRepositoryDecorator) AdvanceOffset(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error {
	if d.AdvanceOffsetFn != nil {
		return d.AdvanceOffsetFn(ctx, params, now)
	}
	return d.UploadSessionRepository.AdvanceOffset(ctx, params, now)
}

func (d *UploadSessionRepositoryDecorator) MarkStaged(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	if d.MarkStagedFn != nil {
		return d.MarkStagedFn(ctx, params, now)
	}
	return d.UploadSessionRepository.MarkStaged(ctx, params, now)
}

func (d *UploadSessionRepositoryDecorator) MarkRejected(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	if d.MarkRejectedFn != nil {
		return d.MarkRejectedFn(ctx, params, now)
	}
	return d.UploadSessionRepository.MarkRejected(ctx, params, now)
}

func (d *UploadSessionRepositoryDecorator) ListActiveUploadForRecovery(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
	if d.ListActiveUploadForRecoveryFn != nil {
		return d.ListActiveUploadForRecoveryFn(ctx)
	}
	return d.UploadSessionRepository.ListActiveUploadForRecovery(ctx)
}

func (d *UploadSessionRepositoryDecorator) ResetOffsetForRecovery(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error {
	if d.ResetOffsetForRecoveryFn != nil {
		return d.ResetOffsetForRecoveryFn(ctx, sessionID, expectedOffset, now)
	}
	return d.UploadSessionRepository.ResetOffsetForRecovery(ctx, sessionID, expectedOffset, now)
}

func (d *UploadSessionRepositoryDecorator) ListStaged(ctx context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error) {
	if d.ListStagedFn != nil {
		return d.ListStagedFn(ctx, now, limit)
	}
	return d.UploadSessionRepository.ListStaged(ctx, now, limit)
}

func (d *UploadSessionRepositoryDecorator) RecordPromotionFailure(ctx context.Context, params ingestion.RecordPromotionFailureParams, now time.Time) error {
	if d.RecordPromotionFailureFn != nil {
		return d.RecordPromotionFailureFn(ctx, params, now)
	}
	return d.UploadSessionRepository.RecordPromotionFailure(ctx, params, now)
}

func (d *UploadSessionRepositoryDecorator) ExpireUploads(ctx context.Context, now time.Time, limit int) (int, error) {
	if d.ExpireUploadsFn != nil {
		return d.ExpireUploadsFn(ctx, now, limit)
	}
	return d.UploadSessionRepository.ExpireUploads(ctx, now, limit)
}

func (d *UploadSessionRepositoryDecorator) ListStagingCleanupCandidates(ctx context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error) {
	if d.ListStagingCleanupCandidatesFn != nil {
		return d.ListStagingCleanupCandidatesFn(ctx, olderThan, afterID, limit)
	}
	return d.UploadSessionRepository.ListStagingCleanupCandidates(ctx, olderThan, afterID, limit)
}

func (d *UploadSessionRepositoryDecorator) MarkStagingDeleted(ctx context.Context, sessionID string, expectedState ingestion.UploadState, now time.Time) error {
	if d.MarkStagingDeletedFn != nil {
		return d.MarkStagingDeletedFn(ctx, sessionID, expectedState, now)
	}
	return d.UploadSessionRepository.MarkStagingDeleted(ctx, sessionID, expectedState, now)
}

// ContentObjectRepositoryDecorator overrides selected ContentObjectRepository
// operations and delegates everything else to the underlying repository.
type ContentObjectRepositoryDecorator struct {
	factory.ContentObjectRepository

	GetBySHA256Fn func(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error)
	ListAfterFn   func(ctx context.Context, afterSHA256 []byte, limit int) ([]ingestion.ContentObject, error)
}

func (d *ContentObjectRepositoryDecorator) GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error) {
	if d.GetBySHA256Fn != nil {
		return d.GetBySHA256Fn(ctx, sha256)
	}
	return d.ContentObjectRepository.GetBySHA256(ctx, sha256)
}

func (d *ContentObjectRepositoryDecorator) ListAfter(ctx context.Context, afterSHA256 []byte, limit int) ([]ingestion.ContentObject, error) {
	if d.ListAfterFn != nil {
		return d.ListAfterFn(ctx, afterSHA256, limit)
	}
	return d.ContentObjectRepository.ListAfter(ctx, afterSHA256, limit)
}

// IngestedVersionRepositoryDecorator overrides selected
// IngestedVersionRepository operations and delegates everything else to the
// underlying repository.
type IngestedVersionRepositoryDecorator struct {
	factory.IngestedVersionRepository

	CommitFn     func(ctx context.Context, params ingestion.CommitVersionParams) error
	GetLatestFn  func(ctx context.Context, sourceID, relativePath string) (ingestion.IngestedVersion, error)
	ListByPathFn func(ctx context.Context, sourceID, relativePath string, limit int) ([]ingestion.IngestedVersion, error)
}

func (d *IngestedVersionRepositoryDecorator) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if d.CommitFn != nil {
		return d.CommitFn(ctx, params)
	}
	return d.IngestedVersionRepository.Commit(ctx, params)
}

func (d *IngestedVersionRepositoryDecorator) GetLatest(ctx context.Context, sourceID, relativePath string) (ingestion.IngestedVersion, error) {
	if d.GetLatestFn != nil {
		return d.GetLatestFn(ctx, sourceID, relativePath)
	}
	return d.IngestedVersionRepository.GetLatest(ctx, sourceID, relativePath)
}

func (d *IngestedVersionRepositoryDecorator) ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]ingestion.IngestedVersion, error) {
	if d.ListByPathFn != nil {
		return d.ListByPathFn(ctx, sourceID, relativePath, limit)
	}
	return d.IngestedVersionRepository.ListByPath(ctx, sourceID, relativePath, limit)
}

// Compile-time checks ensuring every decorator implements its repository interface.
var (
	_ factory.AgentRepository           = (*AgentRepositoryDecorator)(nil)
	_ factory.AgentConfigRepository     = (*AgentConfigRepositoryDecorator)(nil)
	_ factory.SourceRepository          = (*SourceRepositoryDecorator)(nil)
	_ factory.UploadSessionRepository   = (*UploadSessionRepositoryDecorator)(nil)
	_ factory.ContentObjectRepository   = (*ContentObjectRepositoryDecorator)(nil)
	_ factory.IngestedVersionRepository = (*IngestedVersionRepositoryDecorator)(nil)
)
