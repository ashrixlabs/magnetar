package adminservice

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/google/uuid"
)

type AdminVersionRepository interface {
	GetByID(ctx context.Context, id string) (ingestion.IngestedVersion, error)
	List(ctx context.Context, filter ingestion.ListVersionsFilter) (ingestion.ListVersionsResult, error)
}

type AdminUploadRepository interface {
	GetByID(ctx context.Context, id string) (ingestion.UploadSession, error)
	List(ctx context.Context, filter ingestion.ListUploadsFilter) (ingestion.ListUploadsResult, error)
}

type AdminContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error)
}

type ObjectGetter interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetSignedURL(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// AdminService provides read-only administrative inspection of ingested versions
// and upload sessions without exposing internal storage keys.
type AdminService struct {
	versions AdminVersionRepository
	uploads  AdminUploadRepository
	objects  AdminContentObjectRepository
	store    ObjectGetter
}

func NewAdminService(
	versions AdminVersionRepository,
	uploads AdminUploadRepository,
	objects AdminContentObjectRepository,
	store ObjectGetter,
) *AdminService {
	return &AdminService{
		versions: versions,
		uploads:  uploads,
		objects:  objects,
		store:    store,
	}
}

func (s *AdminService) ListVersions(ctx context.Context, filter ingestion.ListVersionsFilter) (ingestion.ListVersionsResult, error) {
	if filter.SourceID != "" {
		if _, err := uuid.Parse(filter.SourceID); err != nil {
			return ingestion.ListVersionsResult{}, fmt.Errorf("%w: invalid source_id", ingestion.ErrInvalidUploadRequest)
		}
	}
	if filter.AgentID != "" {
		if _, err := uuid.Parse(filter.AgentID); err != nil {
			return ingestion.ListVersionsResult{}, fmt.Errorf("%w: invalid agent_id", ingestion.ErrInvalidUploadRequest)
		}
	}
	return s.versions.List(ctx, filter)
}

func (s *AdminService) GetVersion(ctx context.Context, id string) (ingestion.IngestedVersion, error) {
	if _, err := uuid.Parse(id); err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("%w: invalid version_id", ingestion.ErrInvalidUploadRequest)
	}
	return s.versions.GetByID(ctx, id)
}

func (s *AdminService) OpenVersionContent(ctx context.Context, id string) (ingestion.IngestedVersion, io.ReadCloser, error) {
	version, err := s.GetVersion(ctx, id)
	if err != nil {
		return ingestion.IngestedVersion{}, nil, err
	}

	obj, err := s.objects.GetBySHA256(ctx, version.ContentSHA256)
	if err != nil {
		return ingestion.IngestedVersion{}, nil, fmt.Errorf("lookup content object: %w", err)
	}

	reader, err := s.store.Get(ctx, obj.ObjectKey)
	if err != nil {
		return ingestion.IngestedVersion{}, nil, fmt.Errorf("open content object stream: %w", err)
	}

	return version, reader, nil
}

func (s *AdminService) ListUploads(ctx context.Context, filter ingestion.ListUploadsFilter) (ingestion.ListUploadsResult, error) {
	if filter.SourceID != "" {
		if _, err := uuid.Parse(filter.SourceID); err != nil {
			return ingestion.ListUploadsResult{}, fmt.Errorf("%w: invalid source_id", ingestion.ErrInvalidUploadRequest)
		}
	}
	if filter.AgentID != "" {
		if _, err := uuid.Parse(filter.AgentID); err != nil {
			return ingestion.ListUploadsResult{}, fmt.Errorf("%w: invalid agent_id", ingestion.ErrInvalidUploadRequest)
		}
	}
	if filter.Status != nil {
		switch *filter.Status {
		case ingestion.UploadStateUploading, ingestion.UploadStateStaged, ingestion.UploadStateCommitted,
			ingestion.UploadStateExpired, ingestion.UploadStateSuperseded, ingestion.UploadStateRejected:
		default:
			return ingestion.ListUploadsResult{}, fmt.Errorf("%w: invalid upload status", ingestion.ErrInvalidUploadRequest)
		}
	}
	return s.uploads.List(ctx, filter)
}

func (s *AdminService) GetUpload(ctx context.Context, id string) (ingestion.UploadSession, error) {
	if _, err := uuid.Parse(id); err != nil {
		return ingestion.UploadSession{}, fmt.Errorf("%w: invalid upload_id", ingestion.ErrInvalidUploadRequest)
	}
	return s.uploads.GetByID(ctx, id)
}

func (s *AdminService) GetSignedUrl(ctx context.Context, id string, ttl time.Duration) (ingestion.IngestedVersion, string, error) {
	version, err := s.GetVersion(ctx, id)
	if err != nil {
		return ingestion.IngestedVersion{}, "", err
	}

	obj, err := s.objects.GetBySHA256(ctx, version.ContentSHA256)
	if err != nil {
		return ingestion.IngestedVersion{}, "", fmt.Errorf("lookup content object: %w", err)
	}

	signedUrl, err := s.store.GetSignedURL(ctx, obj.ObjectKey, ttl)
	if err != nil {
		return ingestion.IngestedVersion{}, "", fmt.Errorf("open content object stream: %w", err)
	}

	return version, signedUrl, nil
}
