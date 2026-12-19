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

	ErrInvalidChunk               = errors.New("invalid upload chunk")
	ErrInvalidFinalizationRequest = errors.New("invalid upload finalization request")
	ErrChunkTooLarge              = errors.New("upload chunk exceeds maximum size")
	ErrChunkGap                   = errors.New("upload chunk has an offset gap")
	ErrChunkConflict              = errors.New("upload chunk conflicts with previously received bytes")
	ErrStagingRecoveryRequired    = errors.New("staging file requires recovery")
	ErrUploadIncomplete           = errors.New("upload is incomplete")
	ErrUploadAlreadyFinalizing    = errors.New("upload is already being finalized")
	ErrUploadIntegrityMismatch    = errors.New("uploaded content integrity mismatch")

	ErrFinalizerClosed          = errors.New("finalization worker is closed")
	ErrFinalizationBackpressure = errors.New("finalization queue is full")

	ErrSessionNotStaged      = errors.New("upload session is not staged")
	ErrSessionNotFinalizable = errors.New("upload session is not finalizable")
	ErrPromotionConflict     = errors.New("promotion conflicts with existing version")

	ErrPromotionQueueFull = errors.New("promotion queue is full")
	ErrPromotionClosed    = errors.New("promotion service is closed")
	ErrVersionNotFound    = errors.New("ingested version not found")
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

type UploadChunkParams struct {
	AgentID   string
	SessionID string
	Offset    int64
	Data      []byte
}

type UploadChunkResult struct {
	DurableOffset int64
	Duplicate     bool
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

type MarkUploadStagedParams struct {
	AgentID        string
	SessionID      string
	ExpectedSHA256 []byte
}

type CommitVersionParams struct {
	SessionID             string
	AgentID               string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64

	SizeBytes     int64
	ContentSHA256 []byte
	ObjectKey     string

	SourceMtimeNS int64
	SourceCtimeNS int64

	Now time.Time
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

type FinalizeUploadParams struct {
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

type RecoverableUpload struct {
	ID            string
	AgentID       string
	State         UploadState
	DurableOffset int64
	ExpectedSize  int64
	ExpiresAt     time.Time
	StagingKey    string
}

type IngestedVersion struct {
	ID                    string
	SessionID             *string //Ingested Version must not have session_id becuase of deduplicated files
	SourceID              string
	AgentID               string
	RelativePath          string
	ObservationGeneration int64
	ContentSHA256         []byte
	SizeBytes             int64
	CommittedAt           time.Time
}

type ContentObject struct {
	ContentSha256 []byte
	SizeBytes     int64
	ObjectKey     string
	CreatedAt     time.Time
}

type IngestedVersionRepository interface {
	Commit(ctx context.Context, params CommitVersionParams) error
	GetLatest(ctx context.Context, sourceID, relativePath string) (IngestedVersion, error)
	ListByPath(ctx context.Context, sourceID, relativePath string, limit int) ([]IngestedVersion, error)
}

type ListVersionsFilter struct {
	SourceID string
	AgentID  string
	Path     string
	After    *time.Time
	Before   *time.Time
	Limit    int
	Cursor   string
}

type ListVersionsResult struct {
	Items      []IngestedVersion
	NextCursor string
}

type ListUploadsFilter struct {
	SourceID string
	AgentID  string
	Status   *UploadState
	Limit    int
	Cursor   string
}

type ListUploadsResult struct {
	Items      []UploadSession
	NextCursor string
}

// RecordPromotionFailureParams describes a failed STAGED -> COMMITTED attempt.
type RecordPromotionFailureParams struct {
	SessionID    string
	Permanent    bool // true: reject the session; false: retry later
	ErrorCode    string
	ErrorMessage string
	NextRetryAt  time.Time // required when !Permanent
}

func (p RecordPromotionFailureParams) Validate() error {
	if p.SessionID == "" || p.ErrorCode == "" {
		return ErrInvalidUploadRequest
	}
	if !p.Permanent && p.NextRetryAt.IsZero() {
		return ErrInvalidUploadRequest
	}
	return nil
}
