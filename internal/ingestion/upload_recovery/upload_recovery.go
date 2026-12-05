package upload_recovery

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type RecoverableUpload struct {
	ID            string
	AgentID       string
	State         ingestion.UploadState
	DurableOffset int64
	ExpectedSize  int64
	ExpiresAt     time.Time
	StagingKey    string
}

type UploadRecoveryRepository interface {
	ListForRecovery(ctx context.Context) ([]RecoverableUpload, error)

	// ResetOffsetForRecovery resets durable_offset to zero only if the
	// session is still UPLOADING and its offset still equals expectedOffset.
	ResetOffsetForRecovery(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error
}

type UploadRecoveryResult struct {
	ScannedSessions   int
	RecoveredSessions int
	ResetOffsets      int
	TruncatedFiles    int
	RemovedOrphans    int
	StagedSessions    []RecoverableUpload
	TotalStagingBytes int64
}

type UploadRecovery struct {
	repo    UploadRecoveryRepository
	staging staging.RecoveryStorage
	now     func() time.Time
}

func NewUploadRecovery(repo UploadRecoveryRepository, storage staging.RecoveryStorage,
) *UploadRecovery {
	return &UploadRecovery{
		repo:    repo,
		staging: storage,
		now:     time.Now,
	}
}

func (r *UploadRecovery) Recover(ctx context.Context) (UploadRecoveryResult, error) {
	var result UploadRecoveryResult

	if err := ctx.Err(); err != nil {
		return result, err
	}

	// Fetch PostgreSQL state before touching the staging directory.
	// If PostgreSQL is unavailable, we must not classify files as orphans.
	sessions, err := r.repo.ListForRecovery(ctx)
	if err != nil {
		return result, fmt.Errorf("list upload sessions for recovery: %w", err)
	}

	result.ScannedSessions = len(sessions)

	byID := make(map[string]RecoverableUpload, len(sessions))
	for _, session := range sessions {
		if session.ID == "" {
			return result, errors.New("recovery: database returned empty session ID")
		}
		if _, exists := byID[session.ID]; exists {
			return result, fmt.Errorf(
				"recovery: duplicate upload session ID %q",
				session.ID,
			)
		}
		byID[session.ID] = session
	}

	entries, err := r.staging.List()
	if err != nil {
		return result, fmt.Errorf("list staging files: %w", err)
	}

	// First reconcile every session known to PostgreSQL.
	// Files for STAGED and terminal sessions are deliberately retained.
	for _, session := range sessions {
		if err := ctx.Err(); err != nil {
			return result, err
		}

		switch session.State {
		case ingestion.UploadStateUploading:
			changed, truncated, reset, err := r.recoverUploading(ctx, session)
			if err != nil {
				return result, fmt.Errorf(
					"recover uploading session %s: %w",
					session.ID,
					err,
				)
			}

			if changed {
				result.RecoveredSessions++
			}
			if truncated {
				result.TruncatedFiles++
			}
			if reset {
				result.ResetOffsets++
			}

		case ingestion.UploadStateStaged:
			result.StagedSessions = append(result.StagedSessions, session)

		case ingestion.UploadStateCommitted,
			ingestion.UploadStateExpired,
			ingestion.UploadStateSuperseded,
			ingestion.UploadStateRejected:
			// Retain any corresponding file. Retention cleanup is a
			// separate concern and must not be mixed into recovery.

		default:
			return result, fmt.Errorf(
				"recovery: session %s has unknown state %q",
				session.ID,
				session.State,
			)
		}
	}

	// Remove files that have no corresponding database session.
	// This happens only after successfully loading the complete DB snapshot.
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return result, err
		}

		if _, exists := byID[entry.SessionID]; exists {
			continue
		}

		if err := r.staging.Remove(entry.SessionID); err != nil {
			return result, fmt.Errorf(
				"remove orphan staging file %s: %w",
				entry.SessionID,
				err,
			)
		}

		result.RemovedOrphans++
	}

	// Quota initialization must use actual post-recovery disk usage.
	// This includes STAGED and terminal files that we intentionally retained.
	total, err := r.staging.TotalSize()
	if err != nil {
		return result, fmt.Errorf("calculate staging usage after recovery: %w", err)
	}

	result.TotalStagingBytes = total
	return result, nil
}

func (r *UploadRecovery) recoverUploading(ctx context.Context,session RecoverableUpload) (changed, truncated, reset bool, err error) {
	if session.ExpectedSize < 0 || session.DurableOffset < 0 ||
		session.DurableOffset > session.ExpectedSize {
		return false, false, false, fmt.Errorf(
			"invalid offsets: durable=%d expected=%d",
			session.DurableOffset,
			session.ExpectedSize,
		)
	}

	file, err := r.staging.Open(session.ID)
	if err != nil {
		if !errors.Is(err, staging.ErrStagingFileMissing) && !errors.Is(err, os.ErrNotExist) {
			return false, false, false, fmt.Errorf("open staging file: %w", err)
		}

		// No file and no committed bytes: already consistent.
		if session.DurableOffset == 0 {
			return false, false, false, nil
		}

		// PostgreSQL claims bytes are durable, but the staging file is gone.
		// Reset only after establishing that there is no file to preserve.
		if err := r.repo.ResetOffsetForRecovery(ctx,session.ID,session.DurableOffset,r.now()); err != nil {
			return false, false, false, fmt.Errorf(
				"reset offset after missing staging file: %w",
				err,
			)
		}

		return true, false, true, nil
	}

	info, statErr := file.Stat()
	if statErr != nil {
		closeErr := file.Close()
		return false, false, false, errors.Join(
			fmt.Errorf("stat staging file: %w", statErr),
			wrapCloseError(closeErr),
		)
	}

	if !info.Mode().IsRegular() {
		closeErr := file.Close()
		return false, false, false, errors.Join(
			staging.ErrNotRegularFile,
			wrapCloseError(closeErr),
		)
	}

	size := info.Size()
	if size < 0 {
		closeErr := file.Close()
		return false, false, false, errors.Join(
			errors.New("recovery: staging file reported negative size"),
			wrapCloseError(closeErr),
		)
	}

	if err := ctx.Err(); err != nil {
		return false, false, false, errors.Join(err, file.Close())
	}

	switch {
	case size == session.DurableOffset:
		if err := file.Close(); err != nil {
			return false, false, false, fmt.Errorf("close staging file: %w", err)
		}
		return false, false, false, nil

	case size > session.DurableOffset:
		// The file may contain bytes written before a crash, but not
		// acknowledged by PostgreSQL. Discard that uncommitted tail.
		if err := file.Truncate(session.DurableOffset); err != nil {
			closeErr := file.Close()
			return false, false, false, errors.Join(
				fmt.Errorf("truncate uncommitted staging tail: %w", err),
				wrapCloseError(closeErr),
			)
		}

		if err := file.Sync(); err != nil {
			closeErr := file.Close()
			return false, false, false, errors.Join(
				fmt.Errorf("sync truncated staging file: %w", err),
				wrapCloseError(closeErr),
			)
		}

		if err := file.Close(); err != nil {
			return false, false, false, fmt.Errorf("close staging file: %w", err)
		}

		return true, true, false, nil

	default:
		// The file is shorter than PostgreSQL's committed offset.
		// Its contents cannot safely be resumed from that offset.
		// Clear and sync the file before resetting PostgreSQL.
		if err := file.Truncate(0); err != nil {
			closeErr := file.Close()
			return false, false, false, errors.Join(
				fmt.Errorf("truncate incomplete staging file: %w", err),
				wrapCloseError(closeErr),
			)
		}

		if err := file.Sync(); err != nil {
			closeErr := file.Close()
			return false, false, false, errors.Join(
				fmt.Errorf("sync cleared staging file: %w", err),
				wrapCloseError(closeErr),
			)
		}

		if err := file.Close(); err != nil {
			return false, false, false, fmt.Errorf("close staging file: %w", err)
		}

		if err := ctx.Err(); err != nil {
			return false, true, false, err
		}

		if err := r.repo.ResetOffsetForRecovery(
			ctx,
			session.ID,
			session.DurableOffset,
			r.now(),
		); err != nil {
			return false, true, false, fmt.Errorf(
				"reset offset after incomplete staging file: %w",
				err,
			)
		}

		return true, true, true, nil
	}
}

func wrapCloseError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("close staging file: %w", err)
}
