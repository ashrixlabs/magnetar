package grpc

import (
	"errors"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)


func mapUploadError(err error) error {
	switch {
	case errors.Is(err, ingestion.ErrInvalidUploadRequest):
		return status.Error(codes.InvalidArgument, "invalid upload request")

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

	case errors.Is(err, ingestion.ErrContentObjectSizeConflict):
		return status.Error(codes.DataLoss, "stored content metadata is inconsistent")

	default:
		return status.Error(codes.Internal, "internal server error")
	}
}