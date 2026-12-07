package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

// runCommitFailureSuite checks retry bookkeeping on both backends.
// Call it next to runIngestedVersionSuite from the SQLite and Postgres tests.
func runCommitFailureSuite(
	t *testing.T,
	sharedRepo func(t *testing.T) *SharedRepoForDBBackends,
) {
	ctx := context.Background()

	findStaged := func(t *testing.T, h *SharedRepoForDBBackends, at time.Time, id string) (ingestion.UploadSession, bool) {
		t.Helper()
		uploads, err := h.Repos.UploadSessions.ListStaged(ctx, at, 100)
		if err != nil {
			t.Fatalf("ListStaged: %v", err)
		}
		for _, u := range uploads {
			if u.ID == id {
				return u, true
			}
		}
		return ingestion.UploadSession{}, false
	}

	t.Run("TransientFailureHidesSessionUntilRetryTime", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)
		now := time.Now().UTC()

		if _, ok := findStaged(t, h, now, data.session.ID); !ok {
			t.Fatal("fresh staged session must be listed")
		}

		err := h.Repos.UploadSessions.RecordPromotionFailure(ctx, ingestion.RecordPromotionFailureParams{
			SessionID:    data.session.ID,
			ErrorCode:    "PROMOTION_FAILED",
			ErrorMessage: "s3 unavailable",
			NextRetryAt:  now.Add(time.Hour),
		}, now)
		if err != nil {
			t.Fatalf("RecordPromotionFailure: %v", err)
		}

		if _, ok := findStaged(t, h, now.Add(time.Minute), data.session.ID); ok {
			t.Fatal("session must be hidden before next_retry_at")
		}

		got, ok := findStaged(t, h, now.Add(2*time.Hour), data.session.ID)
		if !ok {
			t.Fatal("session must be listed again after next_retry_at")
		}
		if got.RetryCount != 1 {
			t.Fatalf("RetryCount = %d, want 1", got.RetryCount)
		}

		// A second failure increments again.
		err = h.Repos.UploadSessions.RecordPromotionFailure(ctx, ingestion.RecordPromotionFailureParams{
			SessionID:   data.session.ID,
			ErrorCode:   "PROMOTION_FAILED",
			NextRetryAt: now.Add(3 * time.Hour),
		}, now.Add(2*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		got, ok = findStaged(t, h, now.Add(4*time.Hour), data.session.ID)
		if !ok || got.RetryCount != 2 {
			t.Fatalf("after second failure: ok=%v retry_count=%d, want true/2", ok, got.RetryCount)
		}
	})

	t.Run("PermanentFailureRejectsSession", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)
		now := time.Now().UTC()

		err := h.Repos.UploadSessions.RecordPromotionFailure(ctx, ingestion.RecordPromotionFailureParams{
			SessionID:    data.session.ID,
			Permanent:    true,
			ErrorCode:    "STAGING_HASH_MISMATCH",
			ErrorMessage: "staging digest changed",
		}, now)
		if err != nil {
			t.Fatalf("RecordPromotionFailure: %v", err)
		}

		session, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID:   data.session.AgentID,
			SessionID: data.session.ID,
		})
		if err != nil {
			t.Fatalf("GetForUpload: %v", err)
		}
		if session.State != ingestion.UploadStateRejected {
			t.Fatalf("state = %s, want REJECTED", session.State)
		}
		if _, ok := findStaged(t, h, now.Add(24*time.Hour), data.session.ID); ok {
			t.Fatal("rejected session must never be listed")
		}
	})

	t.Run("FailureOnNonStagedSessionIsNoop", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		if err := h.Repos.Versions.Commit(ctx, data.params); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		// A late failure report (racing a concurrent commit) must not undo it.
		err := h.Repos.UploadSessions.RecordPromotionFailure(ctx, ingestion.RecordPromotionFailureParams{
			SessionID: data.session.ID,
			Permanent: true,
			ErrorCode: "STAGING_MISSING",
		}, time.Now().UTC())
		if err != nil {
			t.Fatalf("RecordPromotionFailure on committed session: %v", err)
		}

		session, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID:   data.session.AgentID,
			SessionID: data.session.ID,
		})
		if err != nil {
			t.Fatal(err)
		}
		if session.State != ingestion.UploadStateCommitted {
			t.Fatalf("state = %s, want COMMITTED", session.State)
		}
	})

	t.Run("RejectsInvalidParams", func(t *testing.T) {
		h := sharedRepo(t)
		now := time.Now().UTC()

		for name, p := range map[string]ingestion.RecordPromotionFailureParams{
			"empty session":              {ErrorCode: "X", NextRetryAt: now},
			"empty code":                 {SessionID: "s", NextRetryAt: now},
			"transient without retry at": {SessionID: "s", ErrorCode: "X"},
		} {
			if err := h.Repos.UploadSessions.RecordPromotionFailure(ctx, p, now); err == nil {
				t.Fatalf("%s: expected error", name)
			}
		}
	})
}
