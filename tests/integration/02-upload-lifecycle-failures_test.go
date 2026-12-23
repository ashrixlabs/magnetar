package integration

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IT 3
func TestUploadResumesFromServerOffsetAfterAgentDisconnect(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/resume.bin", 100_003)
	var sid string

	step("upload_first_three_chunks", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, file, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_NEW_SESSION {
			t.Fatalf("disposition = %v, want NEW_SESSION", resp.GetDisposition())
		}
		sid = resp.GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)
		h.AssertProgress(t, sid, 3*lcChunk)
	})

	step("agent_returns_and_resumes_at_server_offset", func(t *testing.T) {
		// The agent lost its local progress; the server offset is authoritative.
		resp := h.OpenUpload(t, ctx, file, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			resp.GetSessionId() != sid || int64(resp.GetDurableOffset()) != 3*lcChunk {
			t.Fatalf("resume = %v session %s offset %d; want RESUMED_SESSION %s offset %d",
				resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset(), sid, 3*lcChunk)
		}
		h.UploadRange(t, ctx, sid, file, int(resp.GetDurableOffset()), len(file.Data))
		h.AssertProgress(t, sid, int64(len(file.Data)))
	})

	step("commit_is_byte_exact", func(t *testing.T) { h.FinishAndVerify(t, ctx, sid, file, 1) })
}

// ---------- IT-04 ----------

func TestLostChunkAckRetryIsSafe(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/lost-ack.bin", 100_003)
	var sid string

	step("chunk_persisted_ack_lost_then_retried", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)

		// Chunk 3 is persisted, but the agent never sees the ACK. (0 indexed)
		if _, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk); err != nil {
			t.Fatalf("chunk 3: %v", err)
		}
		resp, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk) // the retry
		if err != nil {
			t.Fatalf("retry chunk 3: %v", err)
		}
		if !resp.GetDuplicate() || resp.GetDurableOffset() != 4*lcChunk {
			t.Fatalf("retry: duplicate=%v ack=%d, want duplicate ack %d",
				resp.GetDuplicate(), resp.GetDurableOffset(), 4*lcChunk)
		}
		h.AssertProgress(t, sid, 4*lcChunk)
		h.StagingPrefixEquals(t, sid, file, 4*lcChunk)
	})

	step("ambiguous_retries_are_rejected_and_change_nothing", func(t *testing.T) {
		corrupt := file
		corrupt.Data = bytes.Clone(file.Data)
		corrupt.Data[3*lcChunk] ^= 0xFF

		for _, c := range []struct {
			name     string
			f        TestFile
			off, end int
		}{
			{"same_offset_different_bytes", corrupt, 3 * lcChunk, 4 * lcChunk},
			{"overlap_extends_past_durable_offset", file, 3 * lcChunk, 5 * lcChunk},
			{"gap_after_durable_offset", file, 5 * lcChunk, 6 * lcChunk},
		} {
			if _, err := h.SendChunk(ctx, sid, c.f, c.off, c.end); err == nil {
				t.Fatalf("%s: chunk was accepted", c.name)
			}
			h.AssertProgress(t, sid, 4*lcChunk)
			h.StagingPrefixEquals(t, sid, file, 4*lcChunk)
		}
	})

	step("upload_completes_byte_exact", func(t *testing.T) {
		h.UploadRange(t, ctx, sid, file, 4*lcChunk, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// ---------- IT-05 ----------

func TestServerRestartDuringUpload(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/restart.bin", 100_003)
	var sid string

	step("upload_then_restart", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)
		h.Restart(t)
		h.AssertProgress(t, sid, 3*lcChunk) // acknowledged bytes survive
	})

	step("agent_resumes_and_commits", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, file, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			resp.GetSessionId() != sid || int64(resp.GetDurableOffset()) != 3*lcChunk {
			t.Fatalf("resume = %v %s offset %d", resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset())
		}
		h.UploadRange(t, ctx, sid, file, 3*lcChunk, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// // ---------- IT-06 (runtime path) ----------

func TestOffsetCommitFailureDoesNotAcknowledgeBytes(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/offset-fail.bin", 100_003)
	var sid string

	step("fail_after_staging_sync_before_offset_commit", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)

		h.FailNextOffsetCommit()
		if _, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk); err == nil {
			t.Fatal("chunk acknowledged although the offset commit failed")
		}
		// Durable state: DB did not advance; the bytes sit in staging as an
		// uncommitted tail.
		if got := h.Session(t, sid).DurableOffset; got != 3*lcChunk {
			t.Fatalf("database durable_offset = %d, want %d", got, 3*lcChunk)
		}
		if got := h.StagingSize(t, sid); got != 4*lcChunk {
			t.Fatalf("staging size = %d, want %d (tail present)", got, 4*lcChunk)
		}
	})

	step("server_reports_only_committed_bytes", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, file, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			int64(resp.GetDurableOffset()) != 3*lcChunk {
			t.Fatalf("resume = %v offset %d, want RESUMED_SESSION %d",
				resp.GetDisposition(), resp.GetDurableOffset(), 3*lcChunk)
		}
	})

	step("retry_truncates_tail_and_commits_chunk", func(t *testing.T) {
		resp, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk)
		if err != nil {
			t.Fatalf("retry: %v", err)
		}
		if resp.GetDuplicate() || resp.GetDurableOffset() != 4*lcChunk {
			t.Fatalf("retry: duplicate=%v ack=%d, want fresh ack %d",
				resp.GetDuplicate(), resp.GetDurableOffset(), 4*lcChunk)
		}
		h.AssertProgress(t, sid, 4*lcChunk)
		h.StagingPrefixEquals(t, sid, file, 4*lcChunk)
		h.UploadRange(t, ctx, sid, file, 4*lcChunk, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// ---------- IT-07 ----------

func TestStagingFileDisappearsDuringUpload(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/missing.bin", 100_003)
	var sid string

	step("server_refuses_to_guess_when_acknowledged_bytes_are_gone", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)
		if err := h.Staging.FS.Remove(sid); err != nil {
			t.Fatalf("remove staging file: %v", err)
		}
		if _, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk); err == nil {
			t.Fatal("chunk accepted although acknowledged bytes are missing")
		}
		if got := h.Session(t, sid).DurableOffset; got != 3*lcChunk {
			t.Fatalf("database offset changed to %d without recovery", got)
		}
	})

	step("recovery_resets_progress_to_zero", func(t *testing.T) {
		h.Restart(t)
		if got := h.Session(t, sid).DurableOffset; got != 0 {
			t.Fatalf("durable_offset after recovery = %d, want 0", got)
		}
	})

	step("agent_restarts_upload_from_zero", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, file, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			resp.GetSessionId() != sid || resp.GetDurableOffset() != 0 {
			t.Fatalf("resume = %v %s offset %d, want RESUMED_SESSION %s offset 0",
				resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset(), sid)
		}
		h.UploadRange(t, ctx, sid, file, 0, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// ---------- IT-08 ----------

func TestStagingFileShorterThanDurableOffset(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/short.bin", 100_003)
	const survived = 20_000 // bytes left after the "loss"
	var sid string

	step("server_rejects_chunks_while_file_is_short", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 3*lcChunk)

		f, err := h.Staging.FS.Open(sid)
		if err != nil {
			t.Fatalf("open staging file: %v", err)
		}
		if err := f.Truncate(survived); err != nil {
			t.Fatalf("truncate staging file: %v", err)
		}
		_ = f.Sync()
		_ = f.Close()

		if _, err := h.SendChunk(ctx, sid, file, 3*lcChunk, 4*lcChunk); err == nil {
			t.Fatal("chunk accepted although the staging file is shorter than the durable offset")
		}
		if got := h.Session(t, sid).DurableOffset; got != 3*lcChunk {
			t.Fatalf("database offset changed to %d without recovery", got)
		}
	})

	step("recovery_resets_progress_safely", func(t *testing.T) {
		h.Restart(t)
		// Invariant (not a specific policy): never claim more than survived,
		// and DB and disk agree.
		got := h.Session(t, sid).DurableOffset
		if got > survived {
			t.Fatalf("durable_offset = %d after recovery, more than the %d bytes that survived", got, survived)
		}
		if size := h.StagingSizeOrZero(t, sid); size != got {
			t.Fatalf("staging size = %d, database offset = %d: not reconciled", size, got)
		}
	})

	step("agent_resumes_from_reset_offset_and_commits", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, file, 1)
		h.UploadRange(t, ctx, sid, file, int(resp.GetDurableOffset()), len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}

// ---------- IT-09 ----------

func TestRepeatedObservationAfterCommitTransfersNothing(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/once.bin", 100_003)
	var entriesBefore int

	step("commit_the_file_once", func(t *testing.T) {
		sid := h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
		entries, err := h.Staging.FS.List()
		if err != nil {
			t.Fatalf("list staging: %v", err)
		}
		entriesBefore = len(entries)
	})

	step("same_observation_new_path_and_new_generation_need_no_bytes", func(t *testing.T) {
		copyFile := TestFile{Path: "docs/once-copy.bin", Data: file.Data, SHA: file.SHA}
		for _, c := range []struct {
			name string
			f    TestFile
			gen  int64
			want pb.OpenOrResumeUploadResponse_Disposition
		}{
			{"same_observation", file, 1, pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED},
			{"same_content_new_path", copyFile, 1, pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED},
			{"same_content_new_generation", file, 2, pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED},
		} {
			if got := h.OpenUpload(t, ctx, c.f, c.gen).GetDisposition(); got != c.want {
				t.Fatalf("%s: disposition = %v, want %v", c.name, got, c.want)
			}
		}
		entries, err := h.Staging.FS.List()
		if err != nil {
			t.Fatalf("list staging: %v", err)
		}
		if len(entries) != entriesBefore {
			t.Fatalf("staging entries %d -> %d: bytes were staged for an already-committed content", entriesBefore, len(entries))
		}
	})
}

// IT 10

func TestNewGenerationWhileUploadActive(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)

	// A: same content at a newer generation reuses the active session.
	fileA := NewRandomFile(t, "docs/gen-a.bin", 100_003)
	var sidA string
	step("same_content_newer_generation_reuses_session", func(t *testing.T) {
		sidA = h.OpenUpload(t, ctx, fileA, 1).GetSessionId()
		h.UploadRange(t, ctx, sidA, fileA, 0, 2*lcChunk)

		resp := h.OpenUpload(t, ctx, fileA, 2)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			resp.GetSessionId() != sidA || int64(resp.GetDurableOffset()) != 2*lcChunk {
			t.Fatalf("gen 2 = %v %s offset %d, want RESUMED_SESSION %s offset %d",
				resp.GetDisposition(), resp.GetSessionId(), resp.GetDurableOffset(), sidA, 2*lcChunk)
		}
		if got := h.Session(t, sidA).ObservationGeneration; got != 2 {
			t.Fatalf("session generation = %d, want 2", got)
		}
		h.UploadRange(t, ctx, sidA, fileA, 2*lcChunk, len(fileA.Data))
		h.FinishAndVerify(t, ctx, sidA, fileA, 2)
	})

	// B: changed content at a newer generation supersedes the old session.
	v1 := NewRandomFile(t, "docs/gen-b.bin", 100_003)
	v2 := NewRandomFile(t, "docs/gen-b.bin", 90_011)
	var sid1, sid2 string
	step("changed_content_supersedes_old_session", func(t *testing.T) {
		sid1 = h.OpenUpload(t, ctx, v1, 1).GetSessionId()
		h.UploadRange(t, ctx, sid1, v1, 0, 2*lcChunk)

		resp := h.OpenUpload(t, ctx, v2, 2)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_NEW_SESSION || resp.GetSessionId() == sid1 {
			t.Fatalf("gen 2 = %v session %s, want NEW_SESSION different from %s",
				resp.GetDisposition(), resp.GetSessionId(), sid1)
		}
		sid2 = resp.GetSessionId()

		if got := h.Session(t, sid1).State; got != ingestion.UploadStateSuperseded {
			t.Fatalf("old session state = %s, want SUPERSEDED", got)
		}
		if _, err := h.SendChunk(ctx, sid1, v1, 2*lcChunk, 3*lcChunk); err == nil {
			t.Fatal("superseded session still accepts chunks")
		}
	})

	step("new_session_commits_and_stale_generation_is_rejected", func(t *testing.T) {
		h.UploadRange(t, ctx, sid2, v2, 0, len(v2.Data))
		h.FinishAndVerify(t, ctx, sid2, v2, 2)

		versions, err := h.DecoratedRepos.Versions.ListByPath(ctx, h.SourceID, v2.Path, 10)
		if err != nil {
			t.Fatalf("list versions: %v", err)
		}
		if len(versions) != 1 || versions[0].ObservationGeneration != 2 {
			t.Fatalf("versions = %d (gen %d), want only generation 2: the superseded upload must never commit",
				len(versions), versions[0].ObservationGeneration)
		}
		if _, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
			SourceId:              h.SourceID,
			RelativePath:          v1.Path,
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(v1.Data)),
			ExpectedSha256:        v1.SHA[:],
			SourceMtimeNs:         1_700_000_000_000_000_000,
			SourceCtimeNs:         1_700_000_000_000_000_001,
		}, grpc.WaitForReady(true)); err == nil {
			t.Fatal("generation 1 accepted after generation 2 committed")
		}
	})
}

// ---------- IT-11 ----------

func TestAgentDisconnectsImmediatelyAfterFinalization(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/disconnect.bin", 100_003)
	var sid string

	step("disconnect_right_after_session_is_marked_staged", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, len(file.Data))

		repo := h.DecoratedRepos.UploadSessions
		real := repo.UploadSessionRepository
		callCtx, disconnect := context.WithCancel(ctx)
		defer disconnect()
		repo.MarkStagedFn = func(c context.Context, p ingestion.MarkUploadStagedParams, now time.Time) error {
			err := real.MarkStaged(c, p, now)
			if err == nil {
				disconnect() // the agent vanishes once STAGED is durable
			}
			return err
		}

		_, err := h.Client.FinalizeUpload(callCtx, &pb.FinalizeUploadRequest{UploadSessionId: sid}, grpc.WaitForReady(true))
		if status.Code(err) != codes.Canceled {
			t.Fatalf("FinalizeUpload error = %v, want Canceled", err)
		}
		// The agent never saw the result, but the transition is durable.
		if st := h.Session(t, sid).State; st != ingestion.UploadStateStaged && st != ingestion.UploadStateCommitted {
			t.Fatalf("session state = %s, want STAGED or COMMITTED", st)
		}
	})

	step("promotion_completes_without_the_agent", func(t *testing.T) {
		Eventually(t, 10*time.Second, "session to reach COMMITTED", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
	})
}
