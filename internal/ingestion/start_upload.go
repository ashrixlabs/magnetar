package ingestion

import (
	"context"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
)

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

	if s.repo == nil {
		return InitUploadResult{}, fmt.Errorf("upload repository is not configured")
	}

	if s.sessionTTL <= 0 {
		return InitUploadResult{}, fmt.Errorf("upload session TTL must be positive")
	}

	now := s.now()
	return s.repo.InitUpload(ctx, req, now, s.sessionTTL)
}
