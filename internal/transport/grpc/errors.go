package grpc

import (
	"errors"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func mapUploadError(err error) error {
	switch {
	case errors.Is(err, ingestion.ErrInvalidUploadRequest):
		return status.Error(codes.InvalidArgument, "invalid upload request")
	case errors.Is(err, ingestion.ErrInvalidFinalizationRequest):
		return status.Error(codes.InvalidArgument, "invalid upload finalization request")

	case errors.Is(err, ingestion.ErrSourceNotFound):
		// Do not reveal whether the source exists but belongs to another agent.
		return status.Error(codes.NotFound, "source not found")

	case errors.Is(err, ingestion.ErrSourceDisabled):
		return status.Error(codes.FailedPrecondition, "source is disabled")

	case errors.Is(err, ingestion.ErrSourceFileTooLarge):
		return status.Error(codes.ResourceExhausted, "file exceeds source size limit")

	case errors.Is(err, ingestion.ErrStaleUploadObservation):
		return status.Error(codes.FailedPrecondition, "stale observation generation")

	case errors.Is(err, ingestion.ErrUploadObservationConflict):
		return status.Error(codes.Aborted, "observation generation conflicts with existing state")

	case errors.Is(err, ingestion.ErrUploadSessionExpired):
		return status.Error(codes.FailedPrecondition, "upload session expired; submit a new observation")
	case errors.Is(err, ingestion.ErrUploadSessionNotFound):
		return status.Error(codes.NotFound, "upload session not found")
	case errors.Is(err, ingestion.ErrUploadSessionNotActive):
		return status.Error(codes.FailedPrecondition, "upload session is not active")
	case errors.Is(err, ingestion.ErrSessionNotFinalizable):
		return status.Error(codes.FailedPrecondition, "upload session cannot be finalized")
	case errors.Is(err, ingestion.ErrSessionNotStaged):
		return status.Error(codes.FailedPrecondition, "upload session is not staged")
	case errors.Is(err, ingestion.ErrPromotionConflict):
		return status.Error(codes.Aborted, "upload promotion conflicts with existing version")
	case errors.Is(err, ingestion.ErrStagingRecoveryRequired):
		return status.Error(codes.FailedPrecondition, "upload staging requires recovery")

	case errors.Is(err, ingestion.ErrUploadIncomplete):
		return status.Error(codes.FailedPrecondition, "upload is incomplete")
	case errors.Is(err, ingestion.ErrUploadIntegrityMismatch):
		return status.Error(codes.DataLoss, "uploaded content failed integrity verification")
	case errors.Is(err, ingestion.ErrFinalizationBackpressure):
		return resourceExhaustedWithRetry("finalization capacity temporarily exhausted", DefaultUploadRetryAfter)
	case errors.Is(err, ingestion.ErrUploadAlreadyFinalizing):
		return resourceExhaustedWithRetry("upload finalization is already in progress", DefaultUploadRetryAfter)
	case errors.Is(err, ingestion.ErrFinalizerClosed):
		return status.Error(codes.Unavailable, "finalization service is shutting down")
	case errors.Is(err, ingestion.ErrPromotionQueueFull):
		return resourceExhaustedWithRetry("promotion capacity temporarily exhausted", DefaultUploadRetryAfter)
	case errors.Is(err, ingestion.ErrPromotionClosed):
		return status.Error(codes.Unavailable, "promotion service is shutting down")
	case errors.Is(err, ingestion.ErrContentObjectSizeConflict):
		return status.Error(codes.DataLoss, "stored content metadata is inconsistent")
	case errors.Is(err, backpressure.ErrUploadBackpressure):
		return resourceExhaustedWithRetry(
			"upload capacity temporarily exhausted",
			DefaultUploadRetryAfter,
		)

	case errors.Is(err, backpressure.ErrUploadSessionBusy):
		return resourceExhaustedWithRetry(
			"upload session is busy",
			DefaultUploadRetryAfter,
		)

	case errors.Is(err, backpressure.ErrStagingQuotaExceeded):
		return resourceExhaustedWithRetry(
			"staging capacity temporarily exhausted",
			5*time.Second,
		)
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
