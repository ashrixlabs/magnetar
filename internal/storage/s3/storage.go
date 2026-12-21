package s3

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"
)

type ObjectStore interface {
	Head(ctx context.Context, key string) (ObjectInfo, error)
	Put(ctx context.Context, objectKey string, reader io.Reader, size int64, sha256 []byte) (ObjectInfo, error)
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetSignedURL(ctx context.Context, key string, ttl time.Duration) (string, error)
	Delete(ctx context.Context, key string) error
	Verify(ctx context.Context, key string, expectedSHA256 []byte, expectedSize int64) (bool, error)
	List(ctx context.Context, continuationToken string, limit int32) ([]ObjectInfo, string, error)
}

// Test Function
func InitializeStorage(ctx context.Context, cfg Config, logger *slog.Logger) (ObjectStore, error) {
	s3Client, err := NewClient(ctx, cfg)

	if err != nil {
		return nil, fmt.Errorf("initialize object storage client: %w", err)
	}

	if err := s3Client.CheckBucket(ctx); err != nil {
		return nil, fmt.Errorf("validate object storage bucket: %w", err)
	}

	objectStore, err := NewStore(s3Client)
	if err != nil {
		return nil, fmt.Errorf("initialize object storage: %w", err)
	}

	logger.Info("Object Storage initialized")

	return objectStore, nil
}
