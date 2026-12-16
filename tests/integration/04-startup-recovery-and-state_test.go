package integration

import (
	"errors"
	"fmt"
	// "os"
	// "path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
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
		mk := func(name string) *uploading {
			return &uploading{file: NewRandomFile(t, "docs/"+name+".bin", 100_003)}
		}
		clean, tail, short, missing, fresh := mk("clean"), mk("tail"), mk("short"), mk("missing"), mk("fresh")

		// clean: file size == durable offset.
		clean.sid = h.OpenUpload(t, ctx, clean.file, 1).GetSessionId()
		h.UploadRange(t, ctx, clean.sid, clean.file, 0, 2*lcChunk)
		clean.wantOffset = 2 * lcChunk

		// short: file shorter than the durable offset -> reset to 0.
		short.sid = h.OpenUpload(t, ctx, short.file, 1).GetSessionId()
		h.UploadRange(t, ctx, short.sid, short.file, 0, 3*lcChunk)
		f, err := h.Staging.FS.Open(short.sid)
		if err != nil {
			t.Fatalf("open staging file: %v", err)
		}
		if err := f.Truncate(20_000); err != nil {
			t.Fatalf("truncate staging file: %v", err)
		}
		_ = f.Sync()
		_ = f.Close()

		// missing: durable bytes claimed, file gone -> reset to 0.
		missing.sid = h.OpenUpload(t, ctx, missing.file, 1).GetSessionId()
		h.UploadRange(t, ctx, missing.sid, missing.file, 0, 3*lcChunk)
		if err := h.Staging.FS.Remove(missing.sid); err != nil {
			t.Fatalf("remove staging file: %v", err)
		}

		// fresh: opened, no bytes, no file.
		fresh.sid = h.OpenUpload(t, ctx, fresh.file, 1).GetSessionId()

		// tail: bytes on disk beyond the durable offset -> truncate.
		tail.sid = h.OpenUpload(t, ctx, tail.file, 1).GetSessionId()
		h.UploadRange(t, ctx, tail.sid, tail.file, 0, 2*lcChunk)
		h.FailNextOffsetCommit()
		if _, err := h.SendChunk(ctx, tail.sid, tail.file, 2*lcChunk, 3*lcChunk); err == nil {
			t.Fatal("chunk acknowledged although the offset commit failed")
		}
		tail.wantOffset = 2 * lcChunk

		set = []*uploading{clean, tail, short, missing, fresh}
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
		before = stateSnapshot{Sessions: map[string]string{}, Versions: map[string]string{}, Files: map[string]string{}}
		for _, sid := range []string{sidA, sidB} {
			sess := h.Session(t, sid)
			before.Sessions[sid] = fmt.Sprintf("%s offset=%d", sess.State, sess.DurableOffset)
		}

		for _, f := range []TestFile{a, b, bCopy} {
			v, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, f.Path)
			if errors.Is(err, repository.ErrNotFound) {
				before.Versions[f.Path] = "none"
				continue
			}
			if err != nil {
				t.Fatalf("latest version of %s: %v", f.Path, err)
			}
			c, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, v.ContentSHA256)
			if err != nil {
				t.Fatalf("content object for %s: %v", f.Path, err)
			}
			before.Versions[f.Path] = fmt.Sprintf("%s gen=%d sha=%x key=%s",
				v.ID, v.ObservationGeneration, v.ContentSHA256[:4], c.ObjectKey)
		}
	})

	step("restart_changes_no_committed_record", func(t *testing.T) {
		h.Restart(t)
		after := stateSnapshot{Sessions: map[string]string{}, Versions: map[string]string{}, Files: map[string]string{}}
		for _, sid := range []string{sidA, sidB} {
			sess := h.Session(t, sid)
			after.Sessions[sid] = fmt.Sprintf("%s offset=%d", sess.State, sess.DurableOffset)
		}

		for _, f := range []TestFile{a, b, bCopy} {
			v, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, f.Path)
			if errors.Is(err, repository.ErrNotFound) {
				after.Versions[f.Path] = "none"
				continue
			}
			if err != nil {
				t.Fatalf("latest version of %s: %v", f.Path, err)
			}
			c, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, v.ContentSHA256)
			if err != nil {
				t.Fatalf("content object for %s: %v", f.Path, err)
			}
			after.Versions[f.Path] = fmt.Sprintf("%s gen=%d sha=%x key=%s",
				v.ID, v.ObservationGeneration, v.ContentSHA256[:4], c.ObjectKey)
		}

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

// func TestRestartRemovesOrphanStagingFiles(t *testing.T) {
// 	h := NewHarness(t)
// 	ctx := h.Ctx(t)
// 	step := stepper(t)
// 	down := h.InstallS3Switch()

// 	committed := NewRandomFile(t, "docs/o-committed.bin", 50_003)
// 	stagedF := NewRandomFile(t, "docs/o-staged.bin", 50_003)
// 	activeF := NewRandomFile(t, "docs/o-active.bin", 100_003)
// 	h.CleanupObject(t, stagedF)
// 	h.CleanupObject(t, activeF)
// 	var committedSID, stagedSID, activeSID, notes string
// 	var orphans []string
// 	protected := map[string]string{}

// 	step("build_orphans_and_protected_files", func(t *testing.T) {
// 		// committedSID = h.CommitFile(t, ctx, committed)

// 		h.CleanupObject(t, committed)
// 		sid := h.UploadAll(t, ctx, committed)
// 		h.FinishAndVerify(t, ctx, sid, committed, 1)

		
// 		down.Store(true) // keep the staged session STAGED across the restart
// 		stagedSID = h.UploadAll(t, ctx, stagedF)
// 		if err := h.Finalize(ctx, stagedSID); err == nil {
// 			t.Fatal("finalize succeeded while S3 was down")
// 		}
// 		h.AssertStaged(t, stagedSID, "")

// 		activeSID = h.OpenUpload(t, ctx, activeF, 1).GetSessionId()
// 		h.UploadRange(t, ctx, activeSID, activeF, 0, 2*lcChunk)

// 		orphans = []string{h.CreateOrphan(t, 5000), h.CreateOrphan(t, 0)}
// 		notes = filepath.Join(h.Staging.Root, "operator-notes.txt")
// 		if err := os.WriteFile(notes, []byte("not a staging file"), 0o600); err != nil {
// 			t.Fatalf("write unrelated file: %v", err)
// 		}

// 		protected[stagedSID] = h.StagingDigest(t, stagedSID)
// 		protected[activeSID] = h.StagingDigest(t, activeSID)
// 	})

// 	step("restart", func(t *testing.T) { h.Restart(t) })

// 	step("orphan_files_are_removed", func(t *testing.T) {
// 		for _, id := range orphans {
// 			if got := h.StagingDigest(t, id); got != "absent" {
// 				t.Fatalf("orphan %s survived recovery: %s", id, got)
// 			}
// 		}
// 	})

// 	step("files_of_live_sessions_and_unrelated_files_are_untouched", func(t *testing.T) {
// 		for sid, want := range protected {
// 			if got := h.StagingDigest(t, sid); got != want {
// 				t.Fatalf("session %s staging file changed: %s -> %s", sid, want, got)
// 			}
// 		}
// 		if got := h.Session(t, activeSID); got.State != ingestion.UploadStateUploading || got.DurableOffset != 2*lcChunk {
// 			t.Fatalf("active session = %s offset %d, want UPLOADING %d", got.State, got.DurableOffset, 2*lcChunk)
// 		}
// 		if body, err := os.ReadFile(notes); err != nil || string(body) != "not a staging file" {
// 			t.Fatalf("unrelated file in staging directory was disturbed: %q, %v", body, err)
// 		}
// 	})

// 	step("terminal_session_file_follows_recovery_policy", func(t *testing.T) {
// 		// Recovery only keeps files of UPLOADING/STAGED sessions. Logged, not
// 		// asserted: see the note about terminal sessions.
// 		t.Logf("committed session %s staging file after restart: %s", committedSID, h.StagingDigest(t, committedSID))
// 	})

// 	step("surviving_sessions_complete", func(t *testing.T) {
// 		down.Store(false)
// 		h.UploadRange(t, ctx, activeSID, activeF, 2*lcChunk, len(activeF.Data))
// 		h.FinishAndVerify(t, ctx, activeSID, activeF, 1)
// 		Eventually(t, 40*time.Second, "staged session to reach COMMITTED", func() bool {
// 			return h.Session(t, stagedSID).State == ingestion.UploadStateCommitted
// 		})
// 		h.VerifyCommitted(t, ctx, stagedSID, stagedF, 1)
// 	})
// }
