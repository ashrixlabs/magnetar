package ingestion_orchestration

import (
	"context"
	"fmt"
	"time"

	// "errors"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_chunk"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_commit"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_finalize"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_start"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type IngestionOrchestrationService struct {
	uploadRepo  ingestion.UploadRepository
	starter     *upload_start.UploadStartService
	chunkWriter *upload_chunk.UploadChunkService
	finalizer   *upload_finalize.UploadFinalizeService
	committer   *upload_commit.UploadCommitService
}

func NewIngestionOrchestrationService(
	ctx context.Context,
	uploadRepo ingestion.UploadRepository,
	admission *backpressure.UploadAdmission,
	uploadSessionTTL time.Duration,
	stagingStorage staging.Storage,
	stagingStorageQuota *backpressure.StagingQuota,
	maxChunkBytes int,
	maxConcurrentFinalizations int,
	finalizationQueueSize int,
	uploadCommitter *upload_commit.UploadCommitService,
) (*IngestionOrchestrationService, error) {

	// UPLOAD START
	uploadStarter, err := upload_start.NewUploadStartService(
		uploadRepo,
		uploadSessionTTL,
	)

	if err != nil {
		return nil, fmt.Errorf("initialize upload start service: %w", err)
	}

	// UPLOAD CHUNK
	uploadChunkWriter, err := upload_chunk.NewUploadChunkService(
		uploadRepo,
		admission,
		stagingStorageQuota,
		stagingStorage,
		maxChunkBytes,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize upload chunk service: %w", err)
	}

	// UPLOAD FINALIZER (UPLOAD TO STAGED)
	finalizer, err := upload_finalize.NewUploadFinalizeService(
		uploadRepo,
		stagingStorage,
		maxConcurrentFinalizations,
		finalizationQueueSize,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize upload stager: %w", err)
	}

	return &IngestionOrchestrationService{
		uploadRepo:  uploadRepo,
		starter:     uploadStarter,
		chunkWriter: uploadChunkWriter,
		finalizer:   finalizer,
		committer:   uploadCommitter,
	}, nil
}

func (s *IngestionOrchestrationService) OpenOrResumeUpload(ctx context.Context, req ingestion.InitUploadRequest) (ingestion.InitUploadResult, error) {
	return s.starter.OpenOrResumeUpload(ctx, req)
}

func (s *IngestionOrchestrationService) UploadChunk(ctx context.Context, params ingestion.UploadChunkParams) (ingestion.UploadChunkResult, error) {
	return s.chunkWriter.UploadChunk(ctx, params)
}

func (s *IngestionOrchestrationService) FinalizeUpload(ctx context.Context, params ingestion.FinalizeUploadParams) error {
	if ctx == nil || params.AgentID == "" || params.SessionID == "" {
		return ingestion.ErrInvalidFinalizationRequest
	}

	target, err := s.uploadRepo.GetForUpload(ctx, ingestion.GetUploadSessionParams{
		AgentID:   params.AgentID,
		SessionID: params.SessionID,
	})

	if err != nil {
		return fmt.Errorf("load upload session: %w", err)
	}

	switch target.State {
	case ingestion.UploadStateCommitted:
		// A retry after a successful commit is successful.
		return nil

	case ingestion.UploadStateUploading:
		// UPLOADING -> STAGED.
		if err := s.finalizer.FinalizeUpload(
			ctx,
			ingestion.FinalizeUploadParams{
				AgentID:   params.AgentID,
				SessionID: params.SessionID,
			},
		); err != nil {
			return fmt.Errorf("stage upload: %w", err)
		}

		target, err = s.uploadRepo.GetForUpload(
			ctx,
			ingestion.GetUploadSessionParams{
				AgentID:   params.AgentID,
				SessionID: params.SessionID,
			},
		)
		if err != nil {
			return fmt.Errorf("reload staged upload: %w", err)
		}

	case ingestion.UploadStateStaged:
		// A previous request may have staged the file but failed
		// or been cancelled before promotion completed.
		// Do not hash it again in M9.

	default:
		return fmt.Errorf(
			"%w: state=%s",
			ingestion.ErrSessionNotFinalizable,
			target.State,
		)
	}

	switch target.State {
	case ingestion.UploadStateCommitted:
		// Another request or the background scheduler committed it
		// while we were finalizing.
		return nil

	case ingestion.UploadStateStaged:
		// Continue below.

	default:
		return fmt.Errorf(
			"%w: expected STAGED after finalization, got %s",
			ingestion.ErrSessionNotFinalizable,
			target.State,
		)
	}

	if err := s.committer.Commit(ctx, target); err != nil {
		return fmt.Errorf("promote upload: %w", err)
	}

	return nil
}

func (s *IngestionOrchestrationService) Close() {
	s.finalizer.Close()
}
