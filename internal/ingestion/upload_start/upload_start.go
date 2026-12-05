package upload_start

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
)

type UploadStartService struct {
	repo       ingestion.UploadRepository
	sessionTTL time.Duration
	now        func() time.Time
}

func NewUploadStartService(repo ingestion.UploadRepository, sessionTTL time.Duration) (*UploadStartService, error) {
	if repo == nil {
		return nil, errors.New("upload start repository is required")
	}
	if sessionTTL <= 0 {
		return nil, errors.New("upload session TTL must be positive")
	}

	return &UploadStartService{
		repo:       repo,
		sessionTTL: sessionTTL,
		now:        time.Now,
	}, nil
}

func (s *UploadStartService) OpenOrResumeUpload(ctx context.Context, req ingestion.InitUploadRequest) (ingestion.InitUploadResult, error) {
	if req.AgentID == "" {
		return ingestion.InitUploadResult{}, fmt.Errorf(
			"%w: missing authenticated agent",
			ingestion.ErrInvalidUploadRequest,
		)
	}

	if err := validation.ValidateInitUploadRequest(
		req.SourceID,
		req.RelativePath,
		req.ObservationGeneration,
		req.ExpectedSize,
		req.ExpectedSHA256,
	); err != nil {
		return ingestion.InitUploadResult{}, err
	}

	return s.repo.InitUpload(ctx, req, s.now(), s.sessionTTL)
}
