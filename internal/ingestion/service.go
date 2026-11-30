package ingestion

import (
	"context"
	"fmt"
	"time"
)


type UploadService struct {
	repo       UploadRepository
	sessionTTL time.Duration
	now        func() time.Time
}

func NewUploadService(repo UploadRepository, sessionTTL time.Duration) *UploadService {
	return &UploadService{
		repo:       repo,
		sessionTTL: sessionTTL,
		now:        time.Now,
	}
}

func (s *UploadService) OpenOrResumeUpload(ctx context.Context, req InitUploadRequest) (InitUploadResult, error) {
	if req.AgentID == "" {
		return InitUploadResult{}, fmt.Errorf("%w: missing authenticated agent", ErrInvalidUploadRequest)
	}

	if err := ValidateInitUploadRequest(req); err != nil {
		return InitUploadResult{}, err
	}

	if s.repo == nil {
		return InitUploadResult{}, fmt.Errorf("upload repository is not configured")
	}

	if s.sessionTTL <= 0 {
		return InitUploadResult{}, fmt.Errorf("upload session TTL must be positive")
	}

	now := s.now()
	return s.repo.InitUpload(ctx, req, now, s.sessionTTL)
}
