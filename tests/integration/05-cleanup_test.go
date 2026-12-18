package integration

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
)



// Consistently requires cond to hold at every poll for the whole duration.
func Consistently(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if !cond() {
			t.Fatalf("violated within %s: %s", d, what)
		}
	}
}

// fastCleanup stops the server and returns a listener for a restarted one that
// runs cleanup every 100ms with the given grace period. Set hooks on
// h.StagingDec / h.DecoratedRepos, then call h.startServer(t, lis).
func fastCleanup(t *testing.T, h *Harness, grace time.Duration) net.Listener {
	t.Helper()
	h.Cfg.Background.CleanupInterval = config.Duration(100 * time.Millisecond)
	h.srvOpts.Tuning.CleanupStagingGrace = grace // must be non-zero
	return h.StopAndReopen(t)
}

// ---------- IT-30 ----------

func TestExpiredUploadingSessionIsExpiredAndStagingRemoved(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/expire.bin", 100_003)
	var sid string

	h.Cfg.Ingestion.UploadSessionTTL = config.Duration(3 * time.Second)
	h.startServer(t, fastCleanup(t, h, time.Nanosecond))

	step("start_an_upload_then_go_idle", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 2*lcChunk)
		h.AssertProgress(t, sid, 2*lcChunk)
	})

	step("session_expires", func(t *testing.T) {
		Eventually(t, 15*time.Second, "session to become EXPIRED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateExpired
		})
	})

	step("staging_data_is_removed_and_the_removal_recorded", func(t *testing.T) {
		Eventually(t, 10*time.Second, "staging file removed and marked", func() bool {
			return h.CleanedUp(t, ctx, sid)
		})
	})

	step("expired_session_is_dead_but_the_new_observation_can_be_retried", func(t *testing.T) {
		if _, err := h.SendChunk(ctx, sid, file, 2*lcChunk, 3*lcChunk); err == nil {
			t.Fatal("expired session still accepts chunks")
		}
		resp := h.OpenUpload(t, ctx, file, 2)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_NEW_SESSION || resp.GetSessionId() == sid {
			t.Fatalf("retry = %v session %s, want NEW_SESSION different from %s",
				resp.GetDisposition(), resp.GetSessionId(), sid)
		}
		// Must finish inside the 3s TTL.
		h.CleanupObject(t, file)
		h.UploadRange(t, ctx, resp.GetSessionId(), file, 0, len(file.Data))
		h.FinishAndVerify(t, ctx, resp.GetSessionId(), file, 2)
	})
}

// ---------- IT-31 (critical invariant) ----------

func TestCleanupNeverRemovesStagedData(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/staged-protected.bin", 100_003)
	h.CleanupObject(t, file)
	var sid, digest string

	lis := fastCleanup(t, h, time.Nanosecond)
	passes, _ := countCleanupPasses(h)
	h.startServer(t, lis)

	down := h.InstallS3Switch() // S3 down keeps the session in STAGED
	down.Store(true)

	step("hold_a_session_in_STAGED", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, sid, "")
		digest = h.StagingDigest(t, sid)
	})

	step("many_cleanup_passes_leave_staged_data_alone", func(t *testing.T) {
		start := passes.Load()
		Consistently(t, 2*time.Second, "STAGED session keeps its state and staging file", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateStaged &&
				h.StagingDigest(t, sid) == digest
		})
		if got := passes.Load() - start; got < 5 {
			t.Fatalf("only %d cleanup passes ran: the test proved nothing", got)
		}
	})

	step("promotion_still_succeeds_from_the_preserved_file", func(t *testing.T) {
		down.Store(false)
		Eventually(t, 40*time.Second, "session to reach COMMITTED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
	})

	step("once_terminal_the_file_is_cleaned_normally", func(t *testing.T) {
		Eventually(t, 10*time.Second, "staging file removed and marked", func() bool {
			return h.CleanedUp(t, ctx, sid)
		})
	})
}

// ---------- IT-32 ----------

func TestTerminalStagingIsRemovedOnlyAfterGracePeriod(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	committedF := NewRandomFile(t, "docs/g-committed.bin", 50_003)
	rejectedF := NewRandomFile(t, "docs/g-rejected.bin", 50_011)
	v1 := NewRandomFile(t, "docs/g-superseded.bin", 100_003)
	v2 := NewRandomFile(t, "docs/g-superseded.bin", 90_011)
	sids := map[string]string{}

	h.startServer(t, fastCleanup(t, h, 3*time.Second))

	step("create_committed_rejected_and_superseded_sessions", func(t *testing.T) {
		sids["COMMITTED"] = h.CommitFile(t, ctx, committedF)

		sid := h.UploadAll(t, ctx, rejectedF) // corrupted before finalize
		h.CorruptStaging(t, sid, rejectedF, 1000)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize accepted corrupted content")
		}
		if got := h.Session(t, sid).State; got != ingestion.UploadStateRejected {
			t.Fatalf("state = %s, want REJECTED", got)
		}
		sids["REJECTED"] = sid

		sid = h.OpenUpload(t, ctx, v1, 1).GetSessionId() // superseded by new content
		h.UploadRange(t, ctx, sid, v1, 0, 2*lcChunk)
		h.OpenUpload(t, ctx, v2, 2)
		if got := h.Session(t, sid).State; got != ingestion.UploadStateSuperseded {
			t.Fatalf("state = %s, want SUPERSEDED", got)
		}
		sids["SUPERSEDED"] = sid
	})

	step("files_survive_inside_the_grace_period", func(t *testing.T) {
		Consistently(t, 1200*time.Millisecond, "terminal staging files are kept within the grace period", func() bool {
			for _, sid := range sids {
				if h.StagingDigest(t, sid) == "absent" {
					return false
				}
			}
			return true
		})
	})

	step("files_are_removed_after_the_grace_period_and_marked", func(t *testing.T) {
		Eventually(t, 15*time.Second, "all terminal sessions cleaned", func() bool {
			for _, sid := range sids {
				if !h.CleanedUp(t, ctx, sid) {
					return false
				}
			}
			return true
		})
	})
}

// ---------- IT-33 ----------

func TestMarkerFailureAfterDeletionIsRetried(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/marker-fail.bin", 50_003)
	var sid string

	lis := fastCleanup(t, h, time.Nanosecond)
	var failMark atomic.Bool
	var markAttempts atomic.Int32
	failMark.Store(true)
	repo := h.DecoratedRepos.UploadSessions
	realRepo := repo.UploadSessionRepository
	repo.MarkStagingDeletedFn = func(c context.Context, id string, st ingestion.UploadState, now time.Time) error {
		markAttempts.Add(1)
		if failMark.Load() {
			return errInjected
		}
		return realRepo.MarkStagingDeleted(c, id, st, now)
	}
	h.startServer(t, lis)

	sid = h.CommitFile(t, ctx, file)
	step("file_is_deleted_but_the_marker_update_keeps_failing", func(t *testing.T) {
		Eventually(t, 10*time.Second, "file gone, marker unset, update retried", func() bool {
			return h.StagingDigest(t, sid) == "absent" &&
				h.CleanupCandidates(t, ctx)[sid] &&
				markAttempts.Load() >= 3
		})
	})

	step("next_pass_completes_once_the_fault_clears", func(t *testing.T) {
		failMark.Store(false)
		Eventually(t, 10*time.Second, "marker recorded", func() bool {
			return !h.CleanupCandidates(t, ctx)[sid]
		})
		h.VerifyCommitted(t, ctx, sid, file, 1) // committed data untouched
	})
}

// ---------- IT-34 ----------

func TestStagingDeletionFailureStaysEligibleForRetry(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/del-a.bin", 50_003)
	b := NewRandomFile(t, "docs/del-b.bin", 50_011)
	h.CleanupObject(t, a)
	h.CleanupObject(t, b)

	var sidA, sidB, digestA string

	lis := fastCleanup(t, h, time.Nanosecond)
	var stuck atomic.Value // session id whose file cannot be removed
	var failRemove atomic.Bool
	var removeAttempts atomic.Int32
	realStaging := h.StagingDec.Storage
	h.StagingDec.RemoveFn = func(id string) error {
		if v, _ := stuck.Load().(string); v != "" && id == v && failRemove.Load() {
			removeAttempts.Add(1)
			return errInjected
		}
		return realStaging.Remove(id)
	}
	h.startServer(t, lis)

	step("commit_two_sessions_deletion_of_the_first_fails", func(t *testing.T) {
		sidA = h.UploadAll(t, ctx, a)
		stuck.Store(sidA) // armed before the session becomes terminal
		failRemove.Store(true)
		if err := h.Finalize(ctx, sidA); err != nil {
			t.Fatalf("finalize A: %v", err)
		}
		digestA = h.StagingDigest(t, sidA)

		sidB = h.UploadAll(t, ctx, b)
		h.FinishAndVerify(t, ctx, sidB, b, 1)
	})

	step("failure_does_not_stall_other_candidates_or_damage_the_file", func(t *testing.T) {
		Eventually(t, 10*time.Second, "B cleaned while A keeps failing", func() bool {
			return h.CleanedUp(t, ctx, sidB) && removeAttempts.Load() >= 3
		})
		if got := h.StagingDigest(t, sidA); got != digestA {
			t.Fatalf("failed deletion altered the file: %s -> %s", digestA, got)
		}
		if !h.CleanupCandidates(t, ctx)[sidA] {
			t.Fatal("failed item dropped out of cleanup eligibility")
		}
	})

	step("item_is_retried_and_cleaned_after_the_fault_clears", func(t *testing.T) {
		failRemove.Store(false)
		Eventually(t, 10*time.Second, "A cleaned", func() bool { return h.CleanedUp(t, ctx, sidA) })
		h.VerifyCommitted(t, ctx, sidA, a, 1)
	})
}

// ---------- IT-35 ----------

func TestManyCleanupCandidatesArePaginated(t *testing.T) {
	const n = 10
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	sids := make([]string, n)
	files := make([]TestFile, n)

	h.srvOpts.Tuning.CleanupBatchSize = 3 // ten candidates => several pages
	lis := fastCleanup(t, h, time.Nanosecond)
	_, pages := countCleanupPasses(h)
	var block atomic.Bool // no removal succeeds until released
	block.Store(true)
	realStaging := h.StagingDec.Storage
	h.StagingDec.RemoveFn = func(id string) error {
		if block.Load() {
			return errInjected
		}
		return realStaging.Remove(id)
	}
	h.startServer(t, lis)

	step("accumulate_ten_eligible_candidates", func(t *testing.T) {
		for i := range n {
			files[i] = NewRandomFile(t, fmt.Sprintf("docs/many-%02d.bin", i), 5_003+i)
			sids[i] = h.UploadAll(t, ctx, files[i])
			h.FinishAndVerify(t, ctx, sids[i], files[i], 1)
		}
		Eventually(t, 10*time.Second, "every candidate pending with its file intact", func() bool {
			pending := h.CleanupCandidates(t, ctx)
			for _, sid := range sids {
				if !pending[sid] || h.StagingDigest(t, sid) == "absent" {
					return false
				}
			}
			return true
		})
		if pages.Load() == 0 {
			t.Fatal("batch size 3 with 10 candidates never requested a second page")
		}

		
		// release_and_every_candidate_is_processed
		block.Store(false)
		Eventually(t, 20*time.Second, "all ten sessions cleaned", func() bool {
			for _, sid := range sids {
				if !h.CleanedUp(t, ctx, sid) {
					return false
				}
			}
			return true
		})
		for i := range n {
			h.VerifyCommitted(t, ctx, sids[i], files[i], 1)
		}
	})
}

// ---------- IT-36 ----------

func TestRepeatedCleanupPassesCauseNoHarm(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	committedF := NewRandomFile(t, "docs/r-committed.bin", 50_003)
	stagedF := NewRandomFile(t, "docs/r-staged.bin", 50_011)
	activeF := NewRandomFile(t, "docs/r-active.bin", 100_003)
	h.CleanupObject(t, stagedF)
	h.CleanupObject(t, activeF)
	var committedSID, stagedSID, activeSID string
	var sids []string
	var files []TestFile
	var baseline stateSnapshot

	lis := fastCleanup(t, h, time.Nanosecond)
	passes, _ := countCleanupPasses(h)
	h.startServer(t, lis)
	down := h.InstallS3Switch()

	step("build_terminal_staged_and_active_state", func(t *testing.T) {
		committedSID = h.CommitFile(t, ctx, committedF)

		down.Store(true) // the staged session stays STAGED
		stagedSID = h.UploadAll(t, ctx, stagedF)
		if err := h.Finalize(ctx, stagedSID); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, stagedSID, "")

		activeSID = h.OpenUpload(t, ctx, activeF, 1).GetSessionId()
		h.UploadRange(t, ctx, activeSID, activeF, 0, 2*lcChunk)

		sids = []string{committedSID, stagedSID, activeSID}
		files = []TestFile{committedF, stagedF, activeF}
		Eventually(t, 10*time.Second, "terminal session cleaned once", func() bool {
			return h.CleanedUp(t, ctx, committedSID)
		})
		baseline = h.Snapshot(t, ctx, sids, files)
	})

	step("twenty_more_passes_change_nothing", func(t *testing.T) {
		start := passes.Load()
		Eventually(t, 15*time.Second, "20 more cleanup passes", func() bool {
			return passes.Load()-start >= 20
		})
		after := h.Snapshot(t, ctx, sids, files)

		if !reflect.DeepEqual(after, baseline) {
			t.Fatalf("%s\n got  %+v\n want %+v", "repeated cleanup altered persisted state", after, baseline)
		}
	})

	step("protected_work_still_completes", func(t *testing.T) {
		down.Store(false)
		h.UploadRange(t, ctx, activeSID, activeF, 2*lcChunk, len(activeF.Data))
		h.FinishAndVerify(t, ctx, activeSID, activeF, 1)
		Eventually(t, 40*time.Second, "staged session to reach COMMITTED", func() bool {
			return h.Session(t, stagedSID).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, stagedSID, stagedF, 1)
	})
}
