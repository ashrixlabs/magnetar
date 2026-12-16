package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
)

// ---------- IT-12 ----------

func TestFinalizeBeforeAllBytesArrive(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/incomplete.bin", 100_003)
	var sid string

	step("finalize_is_rejected_and_nothing_is_staged", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)

		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize accepted an incomplete upload")
		}
		if got := h.Session(t, sid).State; got != ingestion.UploadStateUploading {
			t.Fatalf("session state = %s, want UPLOADING", got)
		}
		h.AssertProgress(t, sid, 3*lcChunk)
		h.AssertNoLogicalCommit(t, ctx, file)
	})

	step("upload_continues_and_commits", func(t *testing.T) {
		h.UploadRange(t, ctx, sid, file, 3*lcChunk, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// ---------- IT-13 ----------

func TestCorruptedStagedContentIsRejectedAtFinalization(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/corrupt-staged.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	step("flip_one_staged_byte_without_changing_size", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		f, err := h.Staging.FS.Open(sid)
		if err != nil {
			t.Fatalf("open staging file: %v", err)
		}
		if _, err := f.WriteAt([]byte{file.Data[1000] ^ 0xFF}, 1000); err != nil {
			t.Fatalf("corrupt staging file: %v", err)
		}
		_ = f.Sync()
		_ = f.Close()
	})

	step("full_hash_verification_rejects_the_upload", func(t *testing.T) {
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize accepted corrupted content")
		}
		if got := h.Session(t, sid).State; got != ingestion.UploadStateRejected {
			t.Fatalf("session state = %s, want REJECTED", got)
		}
		h.AssertNoLogicalCommit(t, ctx, file)
		if h.ObjectPresent(t, ctx, file) {
			t.Fatal("corrupted upload reached object storage")
		}
		if _, err := h.SendChunk(ctx, sid, file, 0, lcChunk); err == nil {
			t.Fatal("rejected session still accepts chunks")
		}
	})
}

// ---------- IT-14 (a): interrupted before STAGED is durable ----------
func TestFinalizeInterruptedBeforeStagedStaysRecoverable(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/final-before.bin", 100_003)
	var sid string

	step("interrupt_after_hash_verified_before_staged_transition", func(t *testing.T) {
		h.DecoratedRepos.UploadSessions.MarkStagedFn = func(context.Context, ingestion.MarkUploadStagedParams, time.Time) error {
			return errInjected // state is as if the process died right here
		}
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize reported success")
		}
		if got := h.Session(t, sid).State; got != ingestion.UploadStateUploading {
			t.Fatalf("session state = %s, want UPLOADING", got)
		}
	})

	step("restart_keeps_all_bytes_and_state", func(t *testing.T) {
		h.Restart(t)
		if got := h.Session(t, sid).State; got != ingestion.UploadStateUploading {
			t.Fatalf("state after recovery = %s, want UPLOADING", got)
		}
		h.AssertProgress(t, sid, int64(len(file.Data)))
		h.AssertNoLogicalCommit(t, ctx, file)
	})

	step("agent_finalizes_again_and_commits", func(t *testing.T) { h.FinishAndVerify(t, ctx, sid, file, 1) })
}

// ---------- IT-14 (b): interrupted after STAGED is durable ----------

func TestFinalizeInterruptedAfterStagedIsPromotedAfterRestart(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/final-after.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	step("staged_is_durable_but_agent_sees_an_error", func(t *testing.T) {
		repo := h.DecoratedRepos.UploadSessions
		real := repo.UploadSessionRepository
		repo.MarkStagedFn = func(c context.Context, p ingestion.MarkUploadStagedParams, now time.Time) error {
			if err := real.MarkStaged(c, p, now); err != nil {
				return err
			}
			return errInjected
		}
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize reported success")
		}
		// The scheduler may already have promoted it; both states are valid.
		if st := h.Session(t, sid).State; st != ingestion.UploadStateStaged && st != ingestion.UploadStateCommitted {
			t.Fatalf("session state = %s, want STAGED or COMMITTED", st)
		}
	})

	step("restart_completes_promotion_without_the_agent", func(t *testing.T) {
		h.Restart(t)
		Eventually(t, 15*time.Second, "session to reach COMMITTED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
	})
}

// ---------- IT-15 ----------

func TestDuplicateFinalizationRequests(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	puts := h.CountPuts()
	file := NewRandomFile(t, "docs/dup-finalize.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	step("concurrent_finalize_requests_all_succeed", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		h.FinalizeConcurrently(t, ctx, sid, 6)
	})

	step("finalize_after_commit_is_still_ok", func(t *testing.T) {
		if err := h.Finalize(ctx, sid); err != nil {
			t.Fatalf("finalize after commit: %v", err)
		}
	})

	step("exactly_one_logical_commit", func(t *testing.T) {
		h.VerifyCommitted(t, ctx, sid, file, 1)
		h.AssertVersionCount(t, ctx, file, 1)
		if got := puts.Load(); got != 1 {
			t.Fatalf("S3 uploads = %d, want 1", got)
		}
	})
}

// ---------- IT-16 ----------

func TestPromotionSurvivesS3Outage(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	puts := h.CountPuts()
	file := NewRandomFile(t, "docs/s3-outage.bin", 100_003)
	h.CleanupObject(t, file)

	var down atomic.Bool // flipped atomically: the scheduler reads the hook concurrently
	down.Store(true)
	h.ObjectsDec.VerifyFn = func(ctx context.Context, key string, sha []byte, size int64) (bool, error) {
		if down.Load() {
			return false, errS3Down
		}
		return h.Objects.Verify(ctx, key, sha, size)
	}
	var sid string

	step("staged_session_stays_retryable_while_s3_is_down", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, sid, uploadcommit.CodePromotionFailed)
		h.AssertNoLogicalCommit(t, ctx, file)
		if puts.Load() != 0 {
			t.Fatal("object upload attempted despite failed verification")
		}
	})

	step("s3_returns_and_scheduler_completes_promotion", func(t *testing.T) {
		down.Store(false)
		// The scheduler waits out the failure backoff (~5s).
		Eventually(t, 30*time.Second, "session to reach COMMITTED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
	})
}

// ---------- IT-17 ----------
func TestS3UploadSucceedsButDBCommitFails(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	puts := h.CountPuts()
	h.failCommitOnce()
	file := NewRandomFile(t, "docs/db-fail.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	step("object_is_in_s3_but_no_logical_commit_exists", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize succeeded although the DB commit failed")
		}
		h.AssertStaged(t, sid, uploadcommit.CodePromotionFailed)
		h.AssertNoLogicalCommit(t, ctx, file)
		if !h.ObjectPresent(t, ctx, file) || puts.Load() != 1 {
			t.Fatalf("object present = %v, uploads = %d; want present and 1", h.ObjectPresent(t, ctx, file), puts.Load())
		}
	})

	step("retry_verifies_existing_object_and_commits", func(t *testing.T) {
		// An explicit retry is not subject to the scheduler's backoff.
		if err := h.Finalize(ctx, sid); err != nil {
			t.Fatalf("retry: %v", err)
		}
		h.VerifyCommitted(t, ctx, sid, file, 1)
		h.AssertVersionCount(t, ctx, file, 1)
		if got := puts.Load(); got != 1 {
			t.Fatalf("S3 uploads = %d, want 1 (existing object must be verified, not re-uploaded)", got)
		}
	})
}

// ---------- IT-18 ----------

func TestCrashAfterS3UploadBeforeDBCommit(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	puts := h.CountPuts() // decorator persists across Restart
	h.failCommitOnce()
	file := NewRandomFile(t, "docs/crash-after-s3.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	step("state_at_the_crash_point", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize succeeded although the DB commit failed")
		}
		h.AssertStaged(t, sid, "")
		h.AssertNoLogicalCommit(t, ctx, file)
		if !h.ObjectPresent(t, ctx, file) {
			t.Fatal("object missing from S3 at the crash point")
		}
	})

	step("restart_rediscovers_staged_session_and_completes", func(t *testing.T) {
		h.Restart(t)
		// The failed attempt recorded a ~5s retry delay that survives restart.
		Eventually(t, 30*time.Second, "session to reach COMMITTED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
		h.AssertVersionCount(t, ctx, file, 1)
		if got := puts.Load(); got != 1 {
			t.Fatalf("S3 uploads = %d, want 1: recovery must reuse the existing object", got)
		}
	})
}

// ---------- IT-19 ----------

func TestExistingCorruptS3ObjectIsNotAccepted(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	puts := h.CountPuts()
	file := NewRandomFile(t, "docs/bad-object.bin", 100_003)
	h.CleanupObject(t, file)
	bad := bytes.Clone(file.Data)
	bad[500] ^= 0xFF // same size, one flipped byte
	var sid string

	step("plant_corrupt_object_at_the_deterministic_key", func(t *testing.T) {
		sum := sha256.Sum256(bad)
		if _, err := h.Objects.Put(ctx, h.ObjectKey(t, file), bytes.NewReader(bad), int64(len(bad)), sum[:]); err != nil {
			t.Fatalf("plant object: %v", err)
		}
		sid = h.UploadAll(t, ctx, file)
	})

	step("promotion_fails_file_is_rejected_and_nothing_is_committed", func(t *testing.T) {
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize accepted a corrupt existing object")
		}
		s := h.Session(t, sid)
		if s.State != ingestion.UploadStateRejected {
			t.Fatalf("session state = %s, want STAGED (retryable)", s.State)
		}
		h.AssertNoLogicalCommit(t, ctx, file)
		if puts.Load() != 0 {
			t.Fatal("Magnetar overwrote the existing object")
		}
		body, err := h.Objects.Get(ctx, h.ObjectKey(t, file))
		if err != nil {
			t.Fatalf("get object: %v", err)
		}
		defer body.Close()
		if stored, _ := io.ReadAll(body); !bytes.Equal(stored, bad) {
			t.Fatal("existing object was modified")
		}
	})

	// Need to add rejected session can still upload with same generation
	// step("object_file_deleted_so_upload_can_be_promoted", func(t *testing.T) {
	// 	key := h.ObjectKey(t, file)
	// 	_ = h.Objects.Delete(context.Background(), key)
	// 	sid = h.UploadAll(t, ctx, file)
	// 	if err := h.Finalize(ctx, sid); err != nil {
	// 		t.Fatalf("%v", err)
	// 	}
	// 	h.AssertStaged(t, sid, "")
	// 	h.VerifyCommitted(t, ctx, sid, file, 2)
	// })
}



// ---------- IT-20 ----------

func TestPromotionWorkerPanicIsContained(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)

	var panicked atomic.Bool
	h.ObjectsDec.VerifyFn = func(ctx context.Context, key string, sha []byte, size int64) (bool, error) {
		if panicked.CompareAndSwap(false, true) {
			panic("injected promotion panic")
		}
		return h.Objects.Verify(ctx, key, sha, size)
	}
	a := NewRandomFile(t, "docs/panic-a.bin", 50_003)
	b := NewRandomFile(t, "docs/panic-b.bin", 50_003)
	c := NewRandomFile(t, "docs/panic-c.bin", 50_003)
	for _, f := range []TestFile{a, b, c} {
		h.CleanupObject(t, f)
	}
	var sidA string

	step("panicking_job_fails_and_stays_staged", func(t *testing.T) {
		sidA = h.UploadAll(t, ctx, a)
		if err := h.Finalize(ctx, sidA); err == nil {
			t.Fatal("finalize succeeded despite the panic")
		}
		h.AssertStaged(t, sidA, uploadcommit.CodePromotionPanic)
		h.AssertNoLogicalCommit(t, ctx, a)
	})

	step("worker_pool_survives_other_sessions_commit", func(t *testing.T) {
		for _, f := range []TestFile{b, c} {
			sid := h.UploadAll(t, ctx, f)
			if err := h.Finalize(ctx, sid); err != nil {
				t.Fatalf("finalize %s after panic: %v", f.Path, err)
			}
			h.VerifyCommitted(t, ctx, sid, f, 1)
		}
	})

	step("panicked_session_is_rediscovered_and_commits", func(t *testing.T) {
		Eventually(t, 30*time.Second, "panicked session to reach COMMITTED", func() bool {
			return h.Session(t, sidA).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sidA, a, 1)
	})
}


// ---------- IT-21 ----------

func TestConcurrentPromotionAttemptsCommitOnce(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/concurrent.bin", 100_003)
	h.CleanupObject(t, file)

	var puts, commits atomic.Int32
	// A slow upload keeps the session STAGED and in flight long enough for
	// several scheduler scans (200ms) to see it while the RPCs also promote it.
	h.ObjectsDec.PutFn = func(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error) {
		puts.Add(1)
		select {
		case <-time.After(1500 * time.Millisecond):
		case <-ctx.Done():
			return s3.ObjectInfo{}, ctx.Err()
		}
		return h.Objects.Put(ctx, key, body, size, hash)
	}
	repo := h.DecoratedRepos.Versions
	real := repo.IngestedVersionRepository
	repo.CommitFn = func(ctx context.Context, p ingestion.CommitVersionParams) error {
		commits.Add(1)
		return real.Commit(ctx, p)
	}
	var sid string

	step("rpcs_and_scheduler_overlap_on_one_staged_session", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		h.FinalizeConcurrently(t, ctx, sid, 4)
	})

	step("exactly_one_object_one_commit_one_version", func(t *testing.T) {
		h.VerifyCommitted(t, ctx, sid, file, 1)
		h.AssertVersionCount(t, ctx, file, 1)
		if puts.Load() != 1 || commits.Load() != 1 {
			t.Fatalf("S3 uploads = %d, DB commits = %d, want 1 and 1", puts.Load(), commits.Load())
		}
	})
}
