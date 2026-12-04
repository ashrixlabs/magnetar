package ingestion

import (
	"context"
	"errors"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
)

type UploadState string

const (
	UploadStateUploading  UploadState = "UPLOADING"
	UploadStateStaged     UploadState = "STAGED"
	UploadStateCommitted  UploadState = "COMMITTED"
	UploadStateExpired    UploadState = "EXPIRED"
	UploadStateSuperseded UploadState = "SUPERSEDED"
	UploadStateRejected   UploadState = "REJECTED"
)

var (
	ErrInvalidUploadRequest      = validation.ErrInvalidUploadRequest
	ErrSourceNotFound            = errors.New("source not found")
	ErrSourceDisabled            = errors.New("source disabled")
	ErrSourceFileTooLarge        = errors.New("source file too large")
	ErrStaleUploadObservation    = errors.New("stale upload observation")
	ErrUploadObservationConflict = errors.New("upload observation conflicts with existing generation")
	ErrUploadSessionExpired      = errors.New("upload session expired")
	ErrUploadSessionNotFound     = errors.New("upload session not found")
	ErrUploadSessionNotActive    = errors.New("upload session is not active")
	ErrUploadOffsetConflict      = errors.New("upload durable offset conflict")
	ErrInvalidUploadOffset       = errors.New("invalid upload offset")
	ErrContentObjectSizeConflict = errors.New("content hash exists with different size")

	ErrInvalidChunk            = errors.New("invalid upload chunk")
	ErrChunkTooLarge           = errors.New("upload chunk exceeds maximum size")
	ErrChunkGap                = errors.New("upload chunk has an offset gap")
	ErrChunkConflict           = errors.New("upload chunk conflicts with previously received bytes")
	ErrStagingRecoveryRequired = errors.New("staging file requires recovery")
	ErrUploadIncomplete        = errors.New("upload is incomplete")
	ErrUploadAlreadyFinalizing = errors.New("upload is already being finalized")
	ErrUploadIntegrityMismatch = errors.New("uploaded content integrity mismatch")

	ErrFinalizerClosed          = errors.New("finalization worker is closed")
	ErrFinalizationBackpressure = errors.New("finalization queue is full")
)

type InitUploadRequest struct {
	AgentID               string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64
	ExpectedSize          int64
	ExpectedSHA256        []byte
	SourceMtimeNS         int64
	SourceCtimeNS         int64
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
type InitUploadDisposition int

const (
	InitUploadNewSession InitUploadDisposition = iota + 1
	InitUploadResumedSession
	InitUploadAlreadyCommitted
	InitUploadCommittedDeduplicated
)

type InitUploadResult struct {
	Disposition InitUploadDisposition
	Session     *UploadSession
	VersionID   *string
}

type GetUploadSessionParams struct {
	AgentID   string
	SessionID string
}

type AdvanceUploadOffsetParams struct {
	AgentID        string
	SessionID      string
	ExpectedOffset int64
	NewOffset      int64
}

type UploadRepository interface {
	InitUpload(ctx context.Context, req InitUploadRequest, now time.Time, sessionTTL time.Duration) (InitUploadResult, error)
	GetForUpload(ctx context.Context, params GetUploadSessionParams) (UploadSession, error)
	AdvanceOffset(ctx context.Context, params AdvanceUploadOffsetParams, now time.Time) error
	MarkStaged(ctx context.Context, params MarkUploadStagedParams, now time.Time) error
	MarkRejected(ctx context.Context, params MarkUploadStagedParams, now time.Time) error
}

type UploadChunkParams struct {
	AgentID   string
	SessionID string
	Offset    int64
	Data      []byte
}

type UploadChunkResult struct {
	// DurableOffset is the authoritative offset committed in PostgreSQL.
	DurableOffset int64

	// Duplicate indicates that this exact chunk had already been accepted.
	Duplicate bool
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

type CommitVersionParams struct {
	ID                    string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64
	ContentSHA256         []byte
	SizeBytes             int64
	ObjectKey             string
}

type IngestedVersionRepository interface {
	Commit(ctx context.Context, params CommitVersionParams) error
	GetLatest(ctx context.Context, sourceID, relativePath string) (IngestedVersion, error)
	ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]IngestedVersion, error)
}

// MarkUploadStagedParams identifies the authenticated session and the digest
// that was independently calculated from the complete staging file.
type MarkUploadStagedParams struct {
	AgentID        string
	SessionID      string
	ExpectedSHA256 []byte
}
