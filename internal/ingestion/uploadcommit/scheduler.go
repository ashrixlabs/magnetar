package uploadcommit

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

// Run scans for STAGED uploads and schedules them for promotion.
//
// Run returns nil when ctx is cancelled or the service is closed. It does NOT
// return on repository errors: a database blip must not take the server down.
// Failed scans are logged and retried with exponential backoff.
func (s *UploadCommitService) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("scheduler context is nil")
	}
	backoff := s.scanBackoffInitial

	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		err := s.safeScan(ctx)

		switch {
		case err == nil:
			backoff = s.scanBackoffInitial
			if wait(ctx, s.config.ScanInterval) != nil {
				return nil
			}

		case ctx.Err() != nil, errors.Is(err, ingestion.ErrPromotionClosed):
			return nil

		default:
			s.logger.Error("promotion scan failed; will retry",
				"err", err,
				"retry_in", backoff.String(),
			)
			if wait(ctx, backoff) != nil {
				return nil
			}
			backoff = min(backoff*2, s.scanBackoffMax)
		}
	}
}

// safeScan converts a panic during a scan into an error so the scheduler
// goroutine (and therefore the process) survives.
func (s *UploadCommitService) safeScan(ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("promotion scan panicked",
				"panic", fmt.Sprint(r),
				"stack", string(debug.Stack()),
			)
			err = fmt.Errorf("promotion scan panicked: %v", r)
		}
	}()
	return s.scan(ctx)
}

func (s *UploadCommitService) scan(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return nil
	}

	// ListStaged only returns sessions whose next_retry_at has passed, so a
	// session that keeps failing cannot occupy the batch.
	uploads, err := s.uploadSessionRepo.ListStaged(ctx, s.now(), s.config.BatchSize)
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
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
