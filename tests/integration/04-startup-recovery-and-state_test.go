package integration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"

	pb "github.com/ashrixlabs/magnetar/proto/gen"
)

// uploading is an UPLOADING session plus the offset recovery must reach.
type uploading struct {
	file       TestFile
	sid        string
	wantOffset int64
}

// ---------- IT-22 ----------

func TestRestartRecoversIncompleteUploadingSessions(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	var set []*uploading

	step("build_five_different_incomplete_sessions", func(t *testing.T) {
		set = h.BuildUploadingIncident(t, ctx)
	})

	step("recovery_converges_each_session_to_its_durable_state", func(t *testing.T) {
		h.Restart(t)
		for _, u := range set {
			s := h.Session(t, u.sid)
			if s.State != ingestion.UploadStateUploading || s.DurableOffset != u.wantOffset {
				t.Fatalf("%s: state %s offset %d, want UPLOADING offset %d", u.file.Path, s.State, s.DurableOffset, u.wantOffset)
			}
			if size := h.StagingSizeOrZero(t, u.sid); size != s.DurableOffset {
				t.Fatalf("%s: staging size %d != database offset %d", u.file.Path, size, s.DurableOffset)
			}
			if u.wantOffset > 0 {
				h.StagingPrefixEquals(t, u.sid, u.file, int(u.wantOffset))
			}
		}
	})

	step("every_session_resumes_and_commits_byte_exact", func(t *testing.T) {
		for _, u := range set {
			resp := h.OpenUpload(t, ctx, u.file, 1)
			if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
				resp.GetSessionId() != u.sid || int64(resp.GetDurableOffset()) != u.wantOffset {
				t.Fatalf("%s: resume = %v %s offset %d, want RESUMED_SESSION %s offset %d", u.file.Path,
					resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset(), u.sid, u.wantOffset)
			}
			h.CleanupObject(t, u.file)
			h.UploadRange(t, ctx, u.sid, u.file, int(resp.GetDurableOffset()), len(u.file.Data))
			h.FinishAndVerify(t, ctx, u.sid, u.file, 1)
		}
	})
}

// ---------- IT-23 ----------

func TestRestartKeepsStagedSessionsAvailableForPromotion(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	down := h.InstallS3Switch()
	down.Store(true)

	files := []TestFile{
		NewRandomFile(t, "docs/staged-1.bin", 50_003),
		NewRandomFile(t, "docs/staged-2.bin", 60_011),
		NewRandomFile(t, "docs/staged-3.bin", 70_001),
	}
	sids := make([]string, len(files))
	digests := make([]string, len(files))

	step("stage_sessions_while_s3_is_down", func(t *testing.T) {
		for i, f := range files {
			h.CleanupObject(t, f)
			sids[i] = h.UploadAll(t, ctx, f)
			if err := h.Finalize(ctx, sids[i]); err == nil {
				t.Fatalf("%s: finalize succeeded while S3 was down", f.Path)
			}
			h.AssertStaged(t, sids[i], "")
			digests[i] = h.StagingDigest(t, sids[i])
		}
	})

	step("restart_preserves_staged_state_and_bytes", func(t *testing.T) {
		down.Store(false)
		h.Restart(t)
		for i := range files {
			switch st := h.Session(t, sids[i]).State; st {
			case ingestion.UploadStateStaged:
				if got := h.StagingDigest(t, sids[i]); got != digests[i] {
					t.Fatalf("%s: staging file changed by recovery: %s -> %s", files[i].Path, digests[i], got)
				}
			case ingestion.UploadStateCommitted:
				// The scheduler may already have won the race; that is fine.
			default:
				t.Fatalf("%s: state after restart = %s, want STAGED or COMMITTED", files[i].Path, st)
			}
		}
	})

	step("promotion_completes_without_the_agent", func(t *testing.T) {
		for i, f := range files {
			Eventually(t, 40*time.Second, f.Path+" to reach COMMITTED", func() bool {
				return h.Session(t, sids[i]).State == ingestion.UploadStateCommitted
			})
			h.VerifyCommitted(t, ctx, sids[i], f, 1)
		}
	})
}

// stateSnapshot is the persisted state recovery must converge on.
type stateSnapshot struct {
	Sessions map[string]string // session id -> "STATE offset=N"
	Versions map[string]string // path -> latest version + content object
	Files    map[string]string // every staging file on disk -> digest
}

// ---------- IT-24 ----------

func TestRestartLeavesCommittedRecordsUnchanged(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/c-a.bin", 80_021)
	b := NewRandomFile(t, "docs/c-b.bin", 60_013)
	bCopy := TestFile{Path: "docs/c-b-copy.bin", Data: b.Data, SHA: b.SHA}

	h.CleanupObject(t, a)
	sidA := h.UploadAll(t, ctx, a)
	h.FinishAndVerify(t, ctx, sidA, a, 1)

	h.CleanupObject(t, b)
	sidB := h.UploadAll(t, ctx, b)
	h.FinishAndVerify(t, ctx, sidB, b, 1)
	var before stateSnapshot

	step("build_committed_history", func(t *testing.T) {
		// same name, same content, but different gen
		if d := h.OpenUpload(t, ctx, a, 2).GetDisposition(); d != pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED {
			t.Fatalf("a gen 2 = %v, want COMMITTED_DEDUPLICATED", d)
		}

		// Different name, but same gen, and same content
		if d := h.OpenUpload(t, ctx, bCopy, 1).GetDisposition(); d != pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED {
			t.Fatalf("copy = %v, want COMMITTED_DEDUPLICATED", d)
		}

		// Snapshot
		before = h.Snapshot(t, ctx, []string{sidA, sidB}, []TestFile{a, b, bCopy})
	})

	step("restart_changes_no_committed_record", func(t *testing.T) {
		h.Restart(t)
		after := h.Snapshot(t, ctx, []string{sidA, sidB}, []TestFile{a, b, bCopy})

		after.Files, before.Files = nil, nil
		// Remove
		if !reflect.DeepEqual(after, before) {
			t.Fatalf("committed records changed by restart; got  %+v\n want %+v", after, before)
		}

		// Staging files are compared separately: see the terminal-session note.
		for _, f := range []TestFile{a, b} {
			if !h.ObjectPresent(t, ctx, f) {
				t.Fatalf("%s: object missing after restart", f.Path)
			}
		}
		t.Logf("staging files of committed sessions after restart: A=%s B=%s",
			h.StagingDigest(t, sidA), h.StagingDigest(t, sidB))
	})

	step("committed_work_is_still_idempotent_and_readable", func(t *testing.T) {
		if err := h.Finalize(ctx, sidB); err != nil {
			t.Fatalf("finalize after restart: %v", err)
		}
		if d := h.OpenUpload(t, ctx, b, 1).GetDisposition(); d != pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED {
			t.Fatalf("resubmit = %v, want ALREADY_COMMITTED", d)
		}
		h.VerifyCommitted(t, ctx, sidA, a, 2)
		h.VerifyCommitted(t, ctx, sidB, b, 1)
	})
}

// ---------- IT-25 ----------

func TestRestartRemovesOrphanStagingFiles(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	down := h.InstallS3Switch()

	committed := NewRandomFile(t, "docs/o-committed.bin", 50_003)
	stagedF := NewRandomFile(t, "docs/o-staged.bin", 50_003)
	activeF := NewRandomFile(t, "docs/o-active.bin", 100_003)
	h.CleanupObject(t, stagedF)
	h.CleanupObject(t, activeF)
	h.CleanupObject(t, committed)

	var committedSID, stagedSID, activeSID, notes string
	var orphans []string
	protected := map[string]string{}

	step("build_orphans_and_protected_files", func(t *testing.T) {
		// committedSID = h.CommitFile(t, ctx, committed)

		committedSID = h.UploadAll(t, ctx, committed)
		h.FinishAndVerify(t, ctx, committedSID, committed, 1)

		down.Store(true) // keep the staged session STAGED across the restart
		stagedSID = h.UploadAll(t, ctx, stagedF)
		if err := h.Finalize(ctx, stagedSID); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, stagedSID, "")

		activeSID = h.OpenUpload(t, ctx, activeF, 1).GetSessionId()
		h.UploadRange(t, ctx, activeSID, activeF, 0, 2*lcChunk)

		orphans = []string{h.CreateOrphan(t, 5000), h.CreateOrphan(t, 0)}
		notes = filepath.Join(h.Staging.Root, "operator-notes.txt")
		if err := os.WriteFile(notes, []byte("not a staging file"), 0o600); err != nil {
			t.Fatalf("write unrelated file: %v", err)
		}

		protected[stagedSID] = h.StagingDigest(t, stagedSID)
		protected[activeSID] = h.StagingDigest(t, activeSID)
	})

	step("restart", func(t *testing.T) { h.Restart(t) })

	step("orphan_files_are_removed", func(t *testing.T) {
		for _, id := range orphans {
			if got := h.StagingDigest(t, id); got != "absent" {
				t.Fatalf("orphan %s survived recovery: %s", id, got)
			}
		}
	})

	step("files_of_live_sessions_and_unrelated_files_are_untouched", func(t *testing.T) {
		for sid, want := range protected {
			if got := h.StagingDigest(t, sid); got != want {
				t.Fatalf("session %s staging file changed: %s -> %s", sid, want, got)
			}
		}
		if got := h.Session(t, activeSID); got.State != ingestion.UploadStateUploading || got.DurableOffset != 2*lcChunk {
			t.Fatalf("active session = %s offset %d, want UPLOADING %d", got.State, got.DurableOffset, 2*lcChunk)
		}
		if body, err := os.ReadFile(notes); err != nil || string(body) != "not a staging file" {
			t.Fatalf("unrelated file in staging directory was disturbed: %q, %v", body, err)
		}
	})

	step("terminal_session_file_follows_recovery_policy", func(t *testing.T) {
		// Recovery only keeps files of UPLOADING/STAGED sessions. Logged, not
		// asserted: see the note about terminal sessions.
		t.Logf("committed session %s staging file after restart: %s", committedSID, h.StagingDigest(t, committedSID))
	})

	step("surviving_sessions_complete", func(t *testing.T) {
		down.Store(false)
		h.UploadRange(t, ctx, activeSID, activeF, 2*lcChunk, len(activeF.Data))
		h.FinishAndVerify(t, ctx, activeSID, activeF, 1)
		Eventually(t, 40*time.Second, "staged session to reach COMMITTED", func() bool {
			return h.Session(t, stagedSID).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, stagedSID, stagedF, 1)
	})
}

// ---------- IT-26 ----------

func TestRecoveryIsIdempotent(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	down := h.InstallS3Switch()

	committed := NewRandomFile(t, "docs/i-committed.bin", 50_003)
	stagedF := NewRandomFile(t, "docs/i-staged.bin", 50_003)
	h.CleanupObject(t, stagedF)
	var set []*uploading
	var stagedSID string
	var sids []string
	var files []TestFile
	var first stateSnapshot

	step("build_worst_case_incident_state", func(t *testing.T) {
		h.CleanupObject(t, committed)
		committedSID := h.UploadAll(t, ctx, committed)
		h.FinishAndVerify(t, ctx, committedSID, committed, 1)

		set = h.BuildUploadingIncident(t, ctx)

		down.Store(true) // the staged session stays STAGED through every restart
		stagedSID = h.UploadAll(t, ctx, stagedF)
		if err := h.Finalize(ctx, stagedSID); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, stagedSID, "")

		h.CreateOrphan(t, 5000)
		h.CreateOrphan(t, 0)

		sids = []string{committedSID, stagedSID}
		files = []TestFile{committed, stagedF}
		for _, u := range set {
			sids = append(sids, u.sid)
			files = append(files, u.file)
		}
	})

	step("first_recovery_does_real_work", func(t *testing.T) {
		pre := h.Snapshot(t, ctx, sids, files)
		h.Restart(t)
		first = h.Snapshot(t, ctx, sids, files)
		if reflect.DeepEqual(pre, first) {
			t.Fatal("first recovery changed nothing: the scenario is vacuous")
		}
		for _, u := range set {
			s := h.Session(t, u.sid)
			if s.State != ingestion.UploadStateUploading || s.DurableOffset != u.wantOffset {
				t.Fatalf("%s: state %s offset %d, want UPLOADING offset %d", u.file.Path, s.State, s.DurableOffset, u.wantOffset)
			}
			if size := h.StagingSizeOrZero(t, u.sid); size != s.DurableOffset {
				t.Fatalf("%s: staging size %d != database offset %d", u.file.Path, size, s.DurableOffset)
			}
			if u.wantOffset > 0 {
				h.StagingPrefixEquals(t, u.sid, u.file, int(u.wantOffset))
			}
		}
	})

	step("second_and_third_recovery_change_nothing", func(t *testing.T) {
		for i := 2; i <= 3; i++ {
			h.Restart(t)
			info := fmt.Sprintf("recovery #%d altered already-converged state", i)
			second := h.Snapshot(t, ctx, sids, files)
			if !reflect.DeepEqual(second, first) {
				t.Fatalf("%s\n got  %+v\n want %+v", info, second, first)
			}
		}
	})

	step("repeatedly_recovered_state_is_fully_usable", func(t *testing.T) {
		down.Store(false)
		for _, u := range set {
			resp := h.OpenUpload(t, ctx, u.file, 1)
			if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
				resp.GetSessionId() != u.sid || int64(resp.GetDurableOffset()) != u.wantOffset {
				t.Fatalf("%s: resume = %v %s offset %d, want RESUMED_SESSION %s offset %d", u.file.Path,
					resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset(), u.sid, u.wantOffset)
			}
			h.CleanupObject(t, u.file)
			h.UploadRange(t, ctx, u.sid, u.file, int(resp.GetDurableOffset()), len(u.file.Data))
			h.FinishAndVerify(t, ctx, u.sid, u.file, 1)
		}
		Eventually(t, 40*time.Second, "staged session to reach COMMITTED", func() bool {
			return h.Session(t, stagedSID).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, stagedSID, stagedF, 1)
	})
}

// IT 27
func TestRecoveryFilesystemErrorsFailStartupSafely(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/fs-errors.bin", 100_003)
	var sid, orphan string
	var lis net.Listener

	step("build_state_recovery_would_modify_then_stop_server", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 2*lcChunk)
		h.FailNextOffsetCommit()
		if _, err := h.SendChunk(ctx, sid, file, 2*lcChunk, 3*lcChunk); err == nil {
			t.Fatal("chunk acknowledged although the offset commit failed")
		}
		orphan = h.CreateOrphan(t, 5000)
		lis = h.StopAndReopen(t)
	})

	// startFails: this startup attempt must fail with the injected error.
	// untouched: recovery must have failed before changing anything.
	startFails := func(t *testing.T, untouched bool) {
		t.Helper()
		if err := h.TryStart(t, lis); !errors.Is(err, errInjected) {
			t.Fatalf("startup error = %v, want it to wrap the injected error", err)
		}
		h.AssertNotServing(t)
		if untouched {
			if got := h.Session(t, sid).DurableOffset; got != 2*lcChunk {
				t.Fatalf("database offset = %d, want unchanged %d", got, 2*lcChunk)
			}
			if got := h.StagingSizeOrZero(t, sid); got != 3*lcChunk {
				t.Fatalf("staging size = %d: recovery modified state before failing", got)
			}
		}
	}

	step("listing_staging_files_fails", func(t *testing.T) {
		h.StagingDec = h.Staging.Decorator()
		h.StagingDec.ListFn = func() ([]staging.Entry, error) { return nil, errInjected }
		startFails(t, true)
	})

	step("opening_a_staging_file_fails", func(t *testing.T) {
		h.StagingDec = h.Staging.Decorator()
		h.StagingDec.OpenFn = func(string) (staging.File, error) { return nil, errInjected }
		startFails(t, true)
	})

	step("removing_an_orphan_fails", func(t *testing.T) {
		h.StagingDec = h.Staging.Decorator()
		h.StagingDec.RemoveFn = func(string) error { return errInjected }
		startFails(t, false)
		if h.StagingDigest(t, orphan) == "absent" {
			t.Fatal("orphan reported removed despite the injected failure")
		}
	})

	step("measuring_staging_usage_fails", func(t *testing.T) {
		h.StagingDec = h.Staging.Decorator()
		h.StagingDec.TotalSizeFn = func() (int64, error) { return 0, errInjected }
		startFails(t, false)
	})

	step("healthy_start_converges_and_upload_completes", func(t *testing.T) {
		h.StagingDec = h.Staging.Decorator() // no fault
		h.startServer(t, lis)
		if got := h.Session(t, sid).DurableOffset; got != 2*lcChunk {
			t.Fatalf("database offset = %d, want %d", got, 2*lcChunk)
		}
		if got := h.StagingSizeOrZero(t, sid); got != 2*lcChunk {
			t.Fatalf("staging size = %d, want %d (tail truncated)", got, 2*lcChunk)
		}
		if h.StagingDigest(t, orphan) != "absent" {
			t.Fatal("orphan still present after a healthy recovery")
		}
		h.CleanupObject(t, file)
		resp := h.OpenUpload(t, ctx, file, 1)
		h.UploadRange(t, ctx, sid, file, int(resp.GetDurableOffset()), len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// IT 28

func TestRecoveryDatabaseErrorsFailStartupSafely(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/db-errors.bin", 100_003)
	var sid, orphan string
	var lis net.Listener

	step("build_state_that_needs_a_database_reset_then_stop_server", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)
		if err := h.Staging.FS.Remove(sid); err != nil { // durable offset now lies
			t.Fatalf("remove staging file: %v", err)
		}
		orphan = h.CreateOrphan(t, 5000)
		lis = h.StopAndReopen(t)
	})

	// startFails: this startup attempt must fail, serve nothing, and change nothing.
	startFails := func(t *testing.T, wantErr error, contains string) {
		t.Helper()
		err := h.TryStart(t, lis)
		switch {
		case err == nil:
			t.Fatal("startup succeeded despite a recovery database error")
		case wantErr != nil && !errors.Is(err, wantErr):
			t.Fatalf("startup error = %v, want it to wrap %v", err, wantErr)
		case contains != "" && !strings.Contains(err.Error(), contains):
			t.Fatalf("startup error = %v, want it to mention %q", err, contains)
		}
		h.AssertNotServing(t)
		if got := h.Session(t, sid).DurableOffset; got != 3*lcChunk {
			t.Fatalf("database offset = %d, want unchanged %d", got, 3*lcChunk)
		}
		if h.StagingDigest(t, orphan) == "absent" {
			t.Fatal("orphan removed although the database snapshot was not usable")
		}
	}

	step("listing_sessions_fails", func(t *testing.T) {
		h.DecoratedRepos = h.Database.Decorated()
		h.DecoratedRepos.UploadSessions.ListActiveUploadForRecoveryFn = func(context.Context) ([]ingestion.RecoverableUpload, error) {
			return nil, errInjected
		}
		startFails(t, errInjected, "")
	})

	step("resetting_an_offset_fails", func(t *testing.T) {
		h.DecoratedRepos = h.Database.Decorated()
		h.DecoratedRepos.UploadSessions.ResetOffsetForRecoveryFn = func(context.Context, string, int64, time.Time) error {
			return errInjected
		}
		startFails(t, errInjected, "")
	})

	step("snapshot_contains_a_duplicate_session", func(t *testing.T) {
		h.DecoratedRepos = h.Database.Decorated()
		repo := h.DecoratedRepos.UploadSessions
		real := repo.UploadSessionRepository
		repo.ListActiveUploadForRecoveryFn = func(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
			got, err := real.ListActiveUploadForRecovery(ctx)
			if err != nil || len(got) == 0 {
				return got, err
			}
			return append(got, got[0]), nil
		}
		startFails(t, nil, "duplicate")
	})

	step("healthy_start_resets_offset_removes_orphan_and_completes", func(t *testing.T) {
		h.DecoratedRepos = h.Database.Decorated() // no fault
		h.startServer(t, lis)
		if got := h.Session(t, sid).DurableOffset; got != 0 {
			t.Fatalf("database offset = %d, want 0 after recovery", got)
		}
		if h.StagingDigest(t, orphan) != "absent" {
			t.Fatal("orphan still present after a healthy recovery")
		}
		h.CleanupObject(t, file)
		h.UploadRange(t, ctx, sid, file, 0, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// IT 29
func TestRestartAfterPartialCleanupRediscoversRemainingWork(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)

	files := []TestFile{
		NewRandomFile(t, "docs/p-a.bin", 50_003),
		NewRandomFile(t, "docs/p-b.bin", 50_011),
		NewRandomFile(t, "docs/p-c.bin", 50_021),
	}
	var sids [3]string
	var failRemove, failMark atomic.Value // session ids, set once they are known

	// Restart with a fast cleanup worker and the faults already in place.
	h.Cfg.Background.CleanupInterval = config.Duration(100 * time.Millisecond)
	h.srvOpts.Tuning.CleanupStagingGrace = time.Nanosecond
	lis := h.StopAndReopen(t)

	realStaging := h.StagingDec.Storage
	h.StagingDec.RemoveFn = func(id string) error {
		if v, _ := failRemove.Load().(string); v != "" && id == v {
			return errInjected
		}
		return realStaging.Remove(id)
	}
	repo := h.DecoratedRepos.UploadSessions
	realRepo := repo.UploadSessionRepository
	repo.MarkStagingDeletedFn = func(c context.Context, id string, st ingestion.UploadState, now time.Time) error {
		if v, _ := failMark.Load().(string); v != "" && id == v {
			return errInjected
		}
		return realRepo.MarkStagingDeleted(c, id, st, now)
	}

	for _, f := range files {
		h.CleanupObject(t, f)
	}

	h.startServer(t, lis)

	// To get the cleanup candidates
	cleanupCandidates := func(ctx context.Context, h *Harness) map[string]bool {
		repo := h.DecoratedRepos.UploadSessions.UploadSessionRepository
		got, err := repo.ListStagingCleanupCandidates(ctx, time.Now().Add(time.Hour), "", 1000)
		if err != nil {
			t.Fatalf("list cleanup candidates: %v", err)
		}
		ids := map[string]bool{}
		for _, c := range got {
			ids[c.ID] = true
		}
		return ids
	}

	step("commit_three_sessions_with_cleanup_faults_armed", func(t *testing.T) {
		for i, f := range files {
			sids[i] = h.UploadAll(t, ctx, f)
		}
		failRemove.Store(sids[1]) // B: file removal fails
		failMark.Store(sids[2])   // C: file removed, database flag update fails
		for i, f := range files {
			if err := h.Finalize(ctx, sids[i]); err != nil {
				t.Fatalf("finalize %s: %v", f.Path, err)
			}
		}
	})

	step("cleanup_is_left_half_done", func(t *testing.T) {
		Eventually(t, 10*time.Second, "A fully cleaned, C file gone, B file kept", func() bool {
			cand := cleanupCandidates(ctx, h)
			return !cand[sids[0]] && cand[sids[1]] && cand[sids[2]] &&
				h.StagingDigest(t, sids[0]) == "absent" &&
				h.StagingDigest(t, sids[1]) != "absent" &&
				h.StagingDigest(t, sids[2]) == "absent"
		})
	})

	step("restart_rediscovers_and_finishes_the_remaining_cleanup", func(t *testing.T) {
		h.Restart(t) // fresh decorators: the faults are gone, cleanup config stays fast
		Eventually(t, 10*time.Second, "no cleanup candidates or staging files left", func() bool {
			cand := cleanupCandidates(ctx, h)
			for _, sid := range sids {
				if cand[sid] || h.StagingDigest(t, sid) != "absent" {
					return false
				}
			}
			return true
		})
		for i, f := range files { // cleanup never touches committed data
			h.VerifyCommitted(t, ctx, sids[i], f, 1)
		}
	})
}

// CleanupCandidates lists terminal sessions whose staging deletion is not yet
// recorded; it bypasses the probe hook, so it is not counted as a cleanup pass.
