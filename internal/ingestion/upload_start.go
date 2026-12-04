package ingestion

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)


type IngestionService struct {
	repo          UploadRepository
	sessionTTL    time.Duration
	staging       staging.Storage
	maxChunkBytes int
	admission     *backpressure.UploadAdmission
	quota         *backpressure.StagingQuota
	now           func() time.Time
}

func NewIngestionService(
	repo UploadRepository,
	admission *backpressure.UploadAdmission,
	sessionTTL time.Duration,
	quota *backpressure.StagingQuota,
	storage staging.Storage,
	maxChunkBytes int,
) (*IngestionService, error) {
	if repo == nil {
		return nil, errors.New("upload transfer repository is required")
	}
	if admission == nil {
		return nil, errors.New("backpressure admission is required")
	}
	if quota == nil {
		return nil, errors.New("staging quota is required")
	}
	if storage == nil {
		return nil, errors.New("staging storage is required")
	}
	if maxChunkBytes <= 0 {
		return nil, errors.New("maximum chunk size must be positive")
	}

	if sessionTTL <= 0 {
		return nil, fmt.Errorf("upload session TTL must be positive")
	}


	return &IngestionService{
		repo:          repo,
		staging:       storage,
		maxChunkBytes: maxChunkBytes,
		sessionTTL:    sessionTTL,
		now:           time.Now,
		admission:     admission,
		quota:         quota,
	}, nil
}

func (s *IngestionService) OpenOrResumeUpload(ctx context.Context, req InitUploadRequest) (InitUploadResult, error) {
	if req.AgentID == "" {
		return InitUploadResult{}, fmt.Errorf("%w: missing authenticated agent", ErrInvalidUploadRequest)
	}

	if err := validation.ValidateInitUploadRequest(
		req.SourceID, req.RelativePath, req.ObservationGeneration,
		req.ExpectedSize, req.ExpectedSHA256,
	); err != nil {
		return InitUploadResult{}, err
	}

	now := s.now()
	return s.repo.InitUpload(ctx, req, now, s.sessionTTL)
}
