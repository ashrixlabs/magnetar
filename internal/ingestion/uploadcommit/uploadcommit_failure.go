package uploadcommit

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

const (
	defaultFailureBackoffBase = 5 * time.Second
	defaultFailureBackoffMax  = time.Hour

	defaultScanBackoffInitial = time.Second
	defaultScanBackoffMax     = 30 * time.Second

	maxErrorMessageRunes = 1024
	recordFailureTimeout = 5 * time.Second
)

// Codes stored in upload_sessions.last_error_code.
const (
	CodeInvalidSession          = "INVALID_SESSION"
	CodeStagingMissing          = "STAGING_MISSING"
	CodeStagingSizeMismatch     = "STAGING_SIZE_MISMATCH"
	CodeStagingHashMismatch     = "STAGING_HASH_MISMATCH"
	CodePromotionConflict       = "PROMOTION_CONFLICT"
	CodeObjectIntegrityConflict = "OBJECT_INTEGRITY_CONFLICT"
	CodePromotionFailed         = "PROMOTION_FAILED" // transient, retried
	CodePromotionPanic          = "PROMOTION_PANIC"  // transient, retried
)

// promotionError carries a failure classification through error wrapping.
type promotionError struct {
	code      string
	permanent bool
	err       error
}

func (e *promotionError) Error() string { return e.err.Error() }
func (e *promotionError) Unwrap() error { return e.err }

// permanentError marks a failure that retrying can never fix.
func permanentError(code string, err error) error {
	return &promotionError{code: code, permanent: true, err: err}
}

// classify decides whether a promotion failure is permanent (the staged data
// is unusable, so reject the session) or transient (retry with backoff).
func classify(err error) (code string, permanent bool) {
	var pe *promotionError
	if errors.As(err, &pe) {
		return pe.code, pe.permanent
	}

	switch {
	case errors.Is(err, ingestion.ErrPromotionConflict):
		return CodePromotionConflict, true
	case errors.Is(err, ingestion.ErrContentObjectSizeConflict):
		return CodePromotionConflict, true
	case errors.Is(err, s3.ErrObjectIntegrityConflict):
		return CodeObjectIntegrityConflict, true
	}

	// Everything else (S3 timeouts, DB errors, queue pressure, an existing
	// object that fails verification) is treated as transient.
	return CodePromotionFailed, false
}

// failureBackoff returns base * 2^retryCount, capped at max, with +/-20% jitter
// so sessions that failed together (S3 outage) don't all retry in lockstep.
func (s *UploadCommitService) failureBackoff(retryCount int) time.Duration {
	d := s.config.FailureBackoffBase
	for i := 0; i < retryCount && d < s.config.FailureBackoffMax; i++ {
		d *= 2
	}
	d = min(d, s.config.FailureBackoffMax)

	spread := int64(d) / 5
	if spread > 0 {
		d += time.Duration(rand.Int64N(2*spread+1) - spread)
	}
	return d
}

// recordFailure persists a failed attempt so the scheduler stops hammering a
// broken session. It must run BEFORE the job leaves inFlight, otherwise a scan
// could resubmit the session before its next_retry_at is stored.
func (s *UploadCommitService) recordFailure(upload ingestion.UploadSession, cause error) {
	// During shutdown s.ctx is cancelled and in-flight work fails with
	// context errors. That is not the upload's fault.
	if s.ctx.Err() != nil {
		return
	}

	code, permanent := classify(cause)
	now := s.now()

	params := ingestion.RecordPromotionFailureParams{
		SessionID:    upload.ID,
		Permanent:    permanent,
		ErrorCode:    code,
		ErrorMessage: truncateRunes(cause.Error(), maxErrorMessageRunes),
	}

	var retryIn time.Duration
	if !permanent {
		retryIn = s.failureBackoff(upload.RetryCount)
		params.NextRetryAt = now.Add(retryIn)
	}

	// Independent of s.ctx and of the caller: the failure must be recorded
	// even if the original request was cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), recordFailureTimeout)
	defer cancel()

	if err := s.uploadSessionRepo.RecordPromotionFailure(ctx, params, now); err != nil {
		s.logger.Error("record promotion failure",
			"session_id", upload.ID, "code", code, "err", err)
		return
	}

	if permanent {
		s.logger.Error("promotion failed permanently; session rejected",
			"session_id", upload.ID, "code", code, "err", cause)
		return
	}

	s.logger.Warn("promotion failed; will retry",
		"session_id", upload.ID,
		"code", code,
		"attempt", upload.RetryCount+1,
		"retry_in", retryIn.String(),
		"err", cause,
	)
}

func isStagingMissing(err error) bool {
	return errors.Is(err, staging.ErrStagingFileMissing) || errors.Is(err, os.ErrNotExist)
}

func truncateRunes(s string, limit int) string {
	s = strings.ToValidUTF8(s, "?")
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	return string([]rune(s)[:limit])
}
