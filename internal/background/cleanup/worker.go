package cleanup

import (
	"context"
	"errors"
	"log/slog"
	"time"

	// "github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	// "github.com/ashrixlabs/magnetar/internal/reconciliation"
	// "github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

// PassStats describes one cleanup pass.
type PassStats struct {
	Expired       int
	Removed       int // staging files that existed and were removed
	ReleasedBytes int64
	Failures      int // per-session failures; each is retried next pass
	Duration      time.Duration
	Err           error
}

// Observer receives one report per pass. It must not block.
type Observer interface{ PassFinished(PassStats) }

type Config struct {
	Interval     time.Duration
	StagingGrace time.Duration
	BatchSize    int

	Observer  Observer          // optional
	OnRemoved func(bytes int64) // optional: called after a real removal; release the staging quota here
}

type StagingCleanupCandidate struct {
	ID    string
	State ingestion.UploadState
}
type Repository interface {
	ExpireUploads(ctx context.Context, now time.Time, limit int) (int, error)
	ListStagingCleanupCandidates(ctx context.Context, olderThan time.Time, afterID string, limit int) ([]StagingCleanupCandidate, error)
	MarkStagingDeleted(ctx context.Context, sessionID string, expectedState ingestion.UploadState, now time.Time) error
}

type Worker struct {
	repo         Repository
	storage      staging.Storage
	logger       *slog.Logger
	config       Config
	now          func() time.Time
	releaseQuota func(int64) error
}

func New(
	repo Repository,
	storage staging.Storage,
	logger *slog.Logger,
	config Config,
	releaseQuota func(int64) error,
) (*Worker, error) {
	if repo == nil {
		return nil, errors.New("nil cleanup repository")
	}
	if storage == nil {
		return nil, errors.New("nil staging storage")
	}
	if config.Interval <= 0 {
		return nil, errors.New("cleanup interval must be positive")
	}
	if config.StagingGrace < 0 {
		return nil, errors.New("staging grace must not be negative")
	}
	if config.BatchSize <= 0 {
		return nil, errors.New("cleanup batch size must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Worker{
		repo:         repo,
		storage:      storage,
		logger:       logger,
		config:       config,
		now:          time.Now,
		releaseQuota: releaseQuota,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	// Run once immediately so startup does not wait for the first tick.
	if err := w.runOnce(ctx); err != nil && ctx.Err() == nil {
		w.logger.Error("initial staging cleanup pass failed", "error", err)
	}

	ticker := time.NewTicker(w.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			if err := w.runOnce(ctx); err != nil && ctx.Err() == nil {
				w.logger.Error("staging cleanup pass failed", "error", err)
			}
		}
	}
}

func (w *Worker) runOnce(ctx context.Context) error {
	start := time.Now()
	var stats PassStats

	now := w.now().UTC()
	err := w.expireUploads(ctx, now, &stats)
	if err == nil {
		err = w.cleanupStaging(ctx, now.Add(-w.config.StagingGrace), &stats)
	}

	stats.Duration, stats.Err = time.Since(start), err
	if w.config.Observer != nil && ctx.Err() == nil { // a cancelled pass is shutdown, not a result
		w.config.Observer.PassFinished(stats)
	}
	return err
}

func (w *Worker) expireUploads(
	ctx context.Context,
	now time.Time,
	stats *PassStats,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		count, err := w.repo.ExpireUploads(
			ctx,
			now,
			w.config.BatchSize,
		)
		if err != nil {
			return err
		}

		stats.Expired += count

		if count < w.config.BatchSize {
			return nil
		}
	}
}

func (w *Worker) cleanupStaging(
	ctx context.Context,
	cutoff time.Time,
	stats *PassStats,
) error {
	var (
		afterID string
		passErr error
	)

	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(passErr, err)
		}

		candidates, err := w.repo.ListStagingCleanupCandidates(
			ctx,
			cutoff,
			afterID,
			w.config.BatchSize,
		)
		if err != nil {
			return errors.Join(passErr, err)
		}

		if len(candidates) == 0 {
			return passErr
		}

		for _, candidate := range candidates {
			afterID = candidate.ID

			if err := ctx.Err(); err != nil {
				return errors.Join(passErr, err)
			}

			size, existed := w.stagedSize(candidate.ID)
			if err := w.storage.Remove(candidate.ID); err != nil {
				w.logger.Error(
					"failed to remove staging file",
					"session_id", candidate.ID,
					"state", candidate.State,
					"error", err,
				)
				passErr = errors.Join(passErr, err)
				continue
			}
			if existed { // a retry after a failed marker update finds the file gone: nothing to count or release twice
				stats.Removed++
				stats.ReleasedBytes += size
				if w.config.OnRemoved != nil && size > 0 {
					w.config.OnRemoved(size)
				}
			}

			if err := w.repo.MarkStagingDeleted(
				ctx,
				candidate.ID,
				candidate.State,
				w.now().UTC(),
			); err != nil {
				stats.Failures++
				w.logger.Error(
					"failed to mark staging file deleted",
					"session_id", candidate.ID,
					"state", candidate.State,
					"error", err,
				)
				passErr = errors.Join(passErr, err)
			}
		}

		if len(candidates) < w.config.BatchSize {
			return passErr
		}
	}
}

// stagedSize reports the staging file's size and whether it still exists.
func (w *Worker) stagedSize(sessionID string) (int64, bool) {
	f, err := w.storage.Open(sessionID)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, true
	}
	return info.Size(), true
}
