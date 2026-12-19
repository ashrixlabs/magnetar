package ingestion

// import (
// 	"context"
// 	"fmt"
// 	"io"

// 	"github.com/google/uuid"
// )

// type AdminVersionRepository interface {
// 	GetByID(ctx context.Context, id string) (IngestedVersion, error)
// 	List(ctx context.Context, filter ListVersionsFilter) (ListVersionsResult, error)
// }

// type AdminUploadRepository interface {
// 	GetByID(ctx context.Context, id string) (UploadSession, error)
// 	List(ctx context.Context, filter ListUploadsFilter) (ListUploadsResult, error)
// }

// type AdminContentObjectRepository interface {
// 	GetBySHA256(ctx context.Context, sha256 []byte) (ContentObject, error)
// }

// type ObjectGetter interface {
// 	Get(ctx context.Context, key string) (io.ReadCloser, error)
// }

// // AdminService provides read-only administrative inspection of ingested versions
// // and upload sessions without exposing internal storage keys.
// type AdminService struct {
// 	versions AdminVersionRepository
// 	uploads  AdminUploadRepository
// 	objects  AdminContentObjectRepository
// 	store    ObjectGetter
// }

// func NewAdminService(
// 	versions AdminVersionRepository,
// 	uploads AdminUploadRepository,
// 	objects AdminContentObjectRepository,
// 	store ObjectGetter,
// ) *AdminService {
// 	return &AdminService{
// 		versions: versions,
// 		uploads:  uploads,
// 		objects:  objects,
// 		store:    store,
// 	}
// }

// func (s *AdminService) ListVersions(ctx context.Context, filter ListVersionsFilter) (ListVersionsResult, error) {
// 	if filter.SourceID != "" {
// 		if _, err := uuid.Parse(filter.SourceID); err != nil {
// 			return ListVersionsResult{}, fmt.Errorf("%w: invalid source_id", ErrInvalidUploadRequest)
// 		}
// 	}
// 	if filter.AgentID != "" {
// 		if _, err := uuid.Parse(filter.AgentID); err != nil {
// 			return ListVersionsResult{}, fmt.Errorf("%w: invalid agent_id", ErrInvalidUploadRequest)
// 		}
// 	}
// 	return s.versions.List(ctx, filter)
// }

// func (s *AdminService) GetVersion(ctx context.Context, id string) (IngestedVersion, error) {
// 	if _, err := uuid.Parse(id); err != nil {
// 		return IngestedVersion{}, fmt.Errorf("%w: invalid version_id", ErrInvalidUploadRequest)
// 	}
// 	return s.versions.GetByID(ctx, id)
// }

// func (s *AdminService) OpenVersionContent(ctx context.Context, id string) (IngestedVersion, io.ReadCloser, error) {
// 	version, err := s.GetVersion(ctx, id)
// 	if err != nil {
// 		return IngestedVersion{}, nil, err
// 	}

// 	obj, err := s.objects.GetBySHA256(ctx, version.ContentSHA256)
// 	if err != nil {
// 		return IngestedVersion{}, nil, fmt.Errorf("lookup content object: %w", err)
// 	}

// 	reader, err := s.store.Get(ctx, obj.ObjectKey)
// 	if err != nil {
// 		return IngestedVersion{}, nil, fmt.Errorf("open content object stream: %w", err)
// 	}

// 	return version, reader, nil
// }

// func (s *AdminService) ListUploads(ctx context.Context, filter ListUploadsFilter) (ListUploadsResult, error) {
// 	if filter.SourceID != "" {
// 		if _, err := uuid.Parse(filter.SourceID); err != nil {
// 			return ListUploadsResult{}, fmt.Errorf("%w: invalid source_id", ErrInvalidUploadRequest)
// 		}
// 	}
// 	if filter.AgentID != "" {
// 		if _, err := uuid.Parse(filter.AgentID); err != nil {
// 			return ListUploadsResult{}, fmt.Errorf("%w: invalid agent_id", ErrInvalidUploadRequest)
// 		}
// 	}
// 	if filter.Status != nil {
// 		switch *filter.Status {
// 		case UploadStateUploading, UploadStateStaged, UploadStateCommitted,
// 			UploadStateExpired, UploadStateSuperseded, UploadStateRejected:
// 		default:
// 			return ListUploadsResult{}, fmt.Errorf("%w: invalid upload status", ErrInvalidUploadRequest)
// 		}
// 	}
// 	return s.uploads.List(ctx, filter)
// }

// func (s *AdminService) GetUpload(ctx context.Context, id string) (UploadSession, error) {
// 	if _, err := uuid.Parse(id); err != nil {
// 		return UploadSession{}, fmt.Errorf("%w: invalid upload_id", ErrInvalidUploadRequest)
// 	}
// 	return s.uploads.GetByID(ctx, id)
// }
