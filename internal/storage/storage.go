package storage

import (
	"context"
	"fmt"
	"log/slog"
)


// Test Function
func InitializeStorage(ctx context.Context, cfg Config, logger *slog.Logger) (*Store, error) {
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