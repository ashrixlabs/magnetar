package upload_commit

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

func (s *UploadCommitService) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("scheduler context is nil")
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		if err := s.scan(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}

			return err
		}

		if err := wait(ctx, s.config.ScanInterval); err != nil {
			return nil
		}
	}
}

func (s *UploadCommitService) scan(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return nil
	}

	uploads, err := s.uploadSessionRepo.ListStaged(ctx, s.config.BatchSize)
	if err != nil {
		return fmt.Errorf("list staged uploads: %w", err)
	}

	for _, upload := range uploads {
		if err := s.scheduleUntilAccepted(ctx, upload); err != nil {
			return err
		}
	}

	return nil
}

func (s *UploadCommitService) scheduleUntilAccepted(
	ctx context.Context,
	upload ingestion.UploadSession,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		_, err := s.submit(upload)
		if err == nil {
			return nil
		}

		if !errors.Is(err, ingestion.ErrPromotionQueueFull) {
			return fmt.Errorf(
				"schedule promotion for session %s: %w",
				upload.ID,
				err,
			)
		}

		if err := wait(ctx, s.config.RetryInterval); err != nil {
			return err
		}
	}
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
