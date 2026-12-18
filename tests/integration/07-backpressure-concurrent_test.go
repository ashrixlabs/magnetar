package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ---------- helpers ----------

// gate holds requests inside the service until released.
type gate struct {
	entered atomic.Int32
	open    chan struct{}
	once    sync.Once
}

func newGate(h *Harness) *gate {
	g := &gate{open: make(chan struct{})}
	h.t.Cleanup(g.release) // runs before the server stops, so held RPCs never block shutdown
	return g
}

func (g *gate) release() { g.once.Do(func() { close(g.open) }) }

func (g *gate) wait(ctx context.Context) error {
	g.entered.Add(1)
	select {
	case <-g.open:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// blockChunks makes chunk RPCs wait at the gate AFTER their bytes are staged,
// while still holding every admission slot. Call between StopAndReopen and
// startServer so the hook is in place before any RPC can read it.
func (h *Harness) blockChunks(g *gate, only func(ingestion.AdvanceUploadOffsetParams) bool) {
	repo := h.DecoratedRepos.UploadSessions
	real := repo.UploadSessionRepository
	repo.AdvanceOffsetFn = func(ctx context.Context, p ingestion.AdvanceUploadOffsetParams, now time.Time) error {
		if only == nil || only(p) {
			if err := g.wait(ctx); err != nil {
				return err
			}
		}
		return real.AdvanceOffset(ctx, p, now)
	}
}

type rpcResult struct {
	idx  int
	err  error
	took time.Duration
}

func (h *Harness) fireChunks(ctx context.Context, sids []string, files []TestFile) <-chan rpcResult {
	out := make(chan rpcResult, len(sids))
	for i := range sids {
		go func() {
			start := time.Now()
			_, err := h.SendChunk(ctx, sids[i], files[i], 0, len(files[i].Data))
			out <- rpcResult{i, err, time.Since(start)}
		}()
	}
	return out
}

func (h *Harness) fireFinalizes(ctx context.Context, sids []string) <-chan rpcResult {
	out := make(chan rpcResult, len(sids))
	for i := range sids {
		go func() {
			start := time.Now()
			err := h.Finalize(ctx, sids[i])
			out <- rpcResult{i, err, time.Since(start)}
		}()
	}
	return out
}

func collect(t *testing.T, ch <-chan rpcResult, n int, within time.Duration) []rpcResult {
	t.Helper()
	var got []rpcResult
	timeout := time.After(within)
	for len(got) < n {
		select {
		case r := <-ch:
			got = append(got, r)
		case <-timeout:
			t.Fatalf("got %d of %d results within %s", len(got), n, within)
		}
	}
	return got
}

// requireExhausted: every result is an immediate ResourceExhausted rejection.
func requireExhausted(t *testing.T, results []rpcResult, maxTook time.Duration) {
	t.Helper()
	for _, r := range results {
		if status.Code(r.err) != codes.ResourceExhausted {
			t.Fatalf("request %d: error = %v, want ResourceExhausted", r.idx, r.err)
		}
		if r.took > maxTook {
			t.Fatalf("request %d: rejection took %s; admission must reject immediately, not queue", r.idx, r.took)
		}
	}
}

func idxOf(results []rpcResult) []int {
	var out []int
	for _, r := range results {
		out = append(out, r.idx)
	}
	return out
}

func bpFiles(t *testing.T, prefix string, n int) []TestFile {
	files := make([]TestFile, n)
	for i := range files {
		files[i] = NewRandomFile(t, fmt.Sprintf("docs/%s-%02d.bin", prefix, i), 8_000+i) // one chunk each
	}
	return files
}

func openReqFor(sourceID string, f TestFile) *pb.OpenOrResumeUploadRequest {
	return &pb.OpenOrResumeUploadRequest{
		SourceId: sourceID, RelativePath: f.Path, ObservationGeneration: 1,
		ExpectedSize: int64(len(f.Data)), ExpectedSha256: f.SHA[:],
		SourceMtimeNs: 1_700_000_000_000_000_000, SourceCtimeNs: 1_700_000_000_000_000_001,
	}
}

// retryExhausted retries while the server answers ResourceExhausted, as a
// well-behaved agent would.
func retryExhausted(ctx context.Context, fn func() error) error {
	for {
		err := fn()
		if status.Code(err) != codes.ResourceExhausted {
			return err
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// uploadWhole opens, uploads and finalizes f. It returns errors instead of
// failing the test, so it is safe to call from goroutines.
func (h *Harness) uploadWhole(ctx context.Context, sourceID string, f TestFile) (string, error) {
	resp, err := h.Client.OpenOrResumeUpload(ctx, openReqFor(sourceID, f), grpc.WaitForReady(true))
	if err != nil {
		return "", fmt.Errorf("open %s: %w", f.Path, err)
	}
	sid := resp.GetSessionId()
	for off := 0; off < len(f.Data); {
		end := min(off+lcChunk, len(f.Data))
		if err := retryExhausted(ctx, func() error { _, err := h.SendChunk(ctx, sid, f, off, end); return err }); err != nil {
			return sid, fmt.Errorf("chunk at %d of %s: %w", off, f.Path, err)
		}
		off = end
	}
	if err := retryExhausted(ctx, func() error { return h.Finalize(ctx, sid) }); err != nil {
		return sid, fmt.Errorf("finalize %s: %w", f.Path, err)
	}
	return sid, nil
}



// assertCommittedFor checks the latest version of f under sourceID and the
// stored bytes (VerifyCommitted only knows the harness agent's source).
func (h *Harness) assertCommittedFor(t *testing.T, ctx context.Context, sourceID string, f TestFile) {
	t.Helper()
	v, err := h.DecoratedRepos.Versions.GetLatest(ctx, sourceID, f.Path)
	if err != nil {
		t.Fatalf("latest version of %s: %v", f.Path, err)
	}
	if !bytes.Equal(v.ContentSHA256, f.SHA[:]) || v.SizeBytes != int64(len(f.Data)) {
		t.Fatalf("%s: version has sha %x / %d bytes, want %x / %d", f.Path, v.ContentSHA256, v.SizeBytes, f.SHA, len(f.Data))
	}
	body, err := h.Objects.Get(ctx, h.ObjectKey(t, f))
	if err != nil {
		t.Fatalf("get object of %s: %v", f.Path, err)
	}
	defer body.Close()
	stored, err := io.ReadAll(body)
	if err != nil || !bytes.Equal(stored, f.Data) {
		t.Fatalf("%s: stored object differs from the source (err %v)", f.Path, err)
	}
}

func setLimits(h *Harness, uploads, perAgent, staging int) {
	h.Cfg.Ingestion.MaxConcurrentUploads = uploads
	h.Cfg.Ingestion.MaxConcurrentPerAgent = perAgent
	h.Cfg.Ingestion.MaxConcurrentStaging = staging
	h.Cfg.Ingestion.OperationTimeout = config.Duration(30 * time.Second)
}

// ---------- IT-45 ----------

func TestGlobalUploadLimitRejectsExcessWithoutQueuing(t *testing.T) {
	const limit, total = 3, 8
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := bpFiles(t, "global", total)

	setLimits(h, limit, 50, 50)
	lis := h.StopAndReopen(t)
	g := newGate(h)
	h.blockChunks(g, nil)
	h.startServer(t, lis)

	var sids []string
	var results <-chan rpcResult
	var rejectedIdx []int

	step("saturate_the_global_limit", func(t *testing.T) {
		for _, f := range files {
			sids = append(sids, h.OpenUpload(t, ctx, f, 1).GetSessionId())
		}
		results = h.fireChunks(ctx, sids, files)
		Eventually(t, 10*time.Second, "the first requests to be inside the service", func() bool {
			return g.entered.Load() == limit
		})
	})

	step("excess_requests_are_rejected_immediately", func(t *testing.T) {
		rejected := collect(t, results, total-limit, 5*time.Second)
		requireExhausted(t, rejected, 2*time.Second)
		rejectedIdx = idxOf(rejected)
		select {
		case r := <-results:
			t.Fatalf("request %d returned while the gate was closed: %v", r.idx, r.err)
		default: // the accepted requests are still held: nothing was queued silently
		}
	})

	step("accepted_requests_complete_and_rejected_ones_wrote_nothing", func(t *testing.T) {
		g.release()
		for _, r := range collect(t, results, limit, 10*time.Second) {
			if r.err != nil {
				t.Fatalf("accepted request %d failed: %v", r.idx, r.err)
			}
		}
		for _, i := range rejectedIdx {
			if got := h.Session(t, sids[i]).DurableOffset; got != 0 {
				t.Fatalf("rejected session %d has durable offset %d, want 0", i, got)
			}
		}
	})

	step("capacity_returns_and_rejected_requests_succeed_on_retry", func(t *testing.T) {
		for _, i := range rejectedIdx {
			if _, err := h.SendChunk(ctx, sids[i], files[i], 0, len(files[i].Data)); err != nil {
				t.Fatalf("retry of session %d: %v", i, err)
			}
		}
		for i, f := range files {
			h.CleanupObject(t, f)
			h.FinishAndVerify(t, ctx, sids[i], f, 1)
		}
	})
}

// ---------- IT-46 ----------

func TestPerAgentLimitDoesNotBlockOtherAgents(t *testing.T) {
	const limit, total = 2, 4
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	filesA := bpFiles(t, "agent-a", total)
	fileB := NewRandomFile(t, "docs/agent-b.bin", 60_000)
	h.CleanupObject(t, fileB)

	setLimits(h, 50, limit, 50)
	b := h.newAgent(t, "agent-b")
	lis := h.StopAndReopen(t)
	g := newGate(h)
	h.blockChunks(g, func(p ingestion.AdvanceUploadOffsetParams) bool { return p.AgentID == h.AgentID }) // only A is held
	h.startServer(t, lis)

	var sids []string
	var results <-chan rpcResult
	var rejectedIdx []int

	step("agent_a_exceeds_its_own_limit", func(t *testing.T) {
		for _, f := range filesA {
			sids = append(sids, h.OpenUpload(t, ctx, f, 1).GetSessionId())
		}
		results = h.fireChunks(ctx, sids, filesA)
		Eventually(t, 10*time.Second, "agent A's allowed requests to be held", func() bool {
			return g.entered.Load() == limit
		})
		rejected := collect(t, results, total-limit, 5*time.Second)
		requireExhausted(t, rejected, 2*time.Second)
		rejectedIdx = idxOf(rejected)
	})

	step("agent_b_is_unaffected_while_agent_a_is_saturated", func(t *testing.T) {
		if _, err := h.uploadWhole(h.ctxAs(t, b.cred), b.sourceID, fileB); err != nil {
			t.Fatalf("agent B was blocked by agent A's limit: %v", err)
		}
		h.assertCommittedFor(t, ctx, b.sourceID, fileB)
	})

	step("agent_a_recovers_and_completes", func(t *testing.T) {
		g.release()
		for _, r := range collect(t, results, limit, 10*time.Second) {
			if r.err != nil {
				t.Fatalf("accepted request %d failed: %v", r.idx, r.err)
			}
		}
		for _, i := range rejectedIdx {
			if _, err := h.SendChunk(ctx, sids[i], filesA[i], 0, len(filesA[i].Data)); err != nil {
				t.Fatalf("retry of session %d: %v", i, err)
			}
		}
		for i, f := range filesA {
			h.CleanupObject(t, f)
			h.FinishAndVerify(t, ctx, sids[i], f, 1)
		}
	})
}

// ---------- IT-47 (a): exhaustion is rejected safely ----------

func TestStagingQuotaExhaustionIsRejectedSafely(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/quota-a.bin", 100_003)
	small := NewRandomFile(t, "docs/quota-small.bin", 5_000)
	h.CleanupObject(t, small)
	var sidA string

	h.Cfg.Ingestion.MaxStagingBytes = 40_000 // two 16 KiB chunks fit, a third does not
	h.Restart(t)

	step("fill_most_of_the_quota", func(t *testing.T) {
		sidA = h.OpenUpload(t, ctx, a, 1).GetSessionId()
		h.UploadRange(t, ctx, sidA, a, 0, 2*lcChunk)
		h.AssertProgress(t, sidA, 2*lcChunk)
	})

	step("chunk_beyond_the_quota_is_rejected_and_changes_nothing", func(t *testing.T) {
		_, err := h.SendChunk(ctx, sidA, a, 2*lcChunk, 3*lcChunk)
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("error = %v, want ResourceExhausted", err)
		}
		h.AssertProgress(t, sidA, 2*lcChunk) // no partial growth on disk or in the database
		h.StagingPrefixEquals(t, sidA, a, 2*lcChunk)
	})

	step("quota_is_byte_accurate_a_small_file_still_fits", func(t *testing.T) {
		sid, err := h.uploadWhole(ctx, h.SourceID, small) // 32768 + 5000 <= 40000
		if err != nil {
			t.Fatalf("small upload rejected although it fits: %v", err)
		}
		h.VerifyCommitted(t, ctx, sid, small, 1)
	})

	step("rejected_session_is_intact_and_resumable", func(t *testing.T) {
		resp := h.OpenUpload(t, ctx, a, 1)
		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_RESUMED_SESSION ||
			int64(resp.GetDurableOffset()) != 2*lcChunk {
			t.Fatalf("resume = %v offset %d, want RESUMED_SESSION %d", resp.GetDisposition(), resp.GetDurableOffset(), 2*lcChunk)
		}
	})
}

// ---------- IT-47 (b): capacity returns once data is removed ----------


func TestStagingQuotaIsReleasedWhenCleanupRemovesData(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/leak-a.bin", 30_000)
	b := NewRandomFile(t, "docs/leak-b.bin", 30_000)
	h.CleanupObject(t, b)
	var sidA, sidB string

	h.Cfg.Ingestion.MaxStagingBytes = 40_000
	h.Cfg.Background.CleanupInterval = config.Duration(100 * time.Millisecond)
	h.srvOpts.Tuning.CleanupStagingGrace = 2 * time.Second
	h.Restart(t) // from here on, only runtime accounting matters: no restart re-measures the disk

	step("commit_a_so_its_staging_file_counts_against_the_quota", func(t *testing.T) {
		sidA = h.CommitFile(t, ctx, a)
	})

	step("b_is_rejected_while_a_s_file_is_still_staged", func(t *testing.T) {
		sidB = h.OpenUpload(t, ctx, b, 1).GetSessionId()
		_, err := h.SendChunk(ctx, sidB, b, 0, lcChunk)
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("error = %v, want ResourceExhausted", err)
		}
	})

	step("cleanup_empties_the_staging_directory", func(t *testing.T) {
		Eventually(t, 20*time.Second, "A's staging file removed and recorded", func() bool {
			return h.CleanedUp(t, ctx, sidA)
		})
		if total, err := h.Staging.FS.TotalSize(); err != nil || total > 8_000 {
			t.Fatalf("staging directory holds %d bytes (%v); expected it to be empty apart from B", total, err)
		}
	})

	step("quota_capacity_is_available_again", func(t *testing.T) {
		if _, err := h.SendChunk(ctx, sidB, b, 0, lcChunk); err != nil {
			t.Fatalf("still rejected (%v) although the staging directory is empty: "+
				"the quota was never released when cleanup removed A's file", err)
		}
	})
}

// ---------- IT-48 ----------

func TestFinalizationCapacityRejectsExcessWithoutQueuing(t *testing.T) {
	const workers, queue, total = 1, 1, 5
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := bpFiles(t, "final", total)

	h.Cfg.Ingestion.MaxConcurrentFinalizations = workers
	h.Cfg.Ingestion.FinalizationQueueSize = queue
	lis := h.StopAndReopen(t)
	g := newGate(h)
	repo := h.DecoratedRepos.UploadSessions
	real := repo.UploadSessionRepository
	repo.MarkStagedFn = func(c context.Context, p ingestion.MarkUploadStagedParams, now time.Time) error {
		if err := g.wait(c); err != nil { // the single worker is held here
			return err
		}
		return real.MarkStaged(c, p, now)
	}
	h.startServer(t, lis)

	var sids []string
	var results <-chan rpcResult
	var rejectedIdx []int

	step("saturate_the_worker_and_the_queue", func(t *testing.T) {
		for _, f := range files {
			h.CleanupObject(t, f)
			sids = append(sids, h.UploadAll(t, ctx, f))
		}
		results = h.fireFinalizes(ctx, sids)
		Eventually(t, 10*time.Second, "the worker to be held inside finalization", func() bool {
			return g.entered.Load() == workers
		})
	})

	step("excess_finalizations_are_rejected_immediately", func(t *testing.T) {
		rejected := collect(t, results, total-workers-queue, 5*time.Second)
		requireExhausted(t, rejected, 2*time.Second)
		rejectedIdx = idxOf(rejected)
	})

	step("accepted_finalizations_complete_after_release", func(t *testing.T) {
		g.release()
		for _, r := range collect(t, results, workers+queue, 20*time.Second) {
			if r.err != nil {
				t.Fatalf("accepted finalization %d failed: %v", r.idx, r.err)
			}
		}
	})

	step("capacity_returns_and_rejected_sessions_finalize_on_retry", func(t *testing.T) {
		for _, i := range rejectedIdx {
			if err := h.Finalize(ctx, sids[i]); err != nil {
				t.Fatalf("retry of session %d: %v", i, err)
			}
		}
		for i, f := range files {
			h.VerifyCommitted(t, ctx, sids[i], f, 1)
		}
	})
}

// ---------- IT-49 ----------

func TestSimultaneousLargeUploadsDoNotCorruptEachOther(t *testing.T) {
	const n = 6
	h := NewHarness(t)
	ctx := h.Ctx(t)
	files := make([]TestFile, n)
	for i := range files {
		files[i] = NewRandomFile(t, fmt.Sprintf("docs/big-%d.bin", i), 400_000+i*1_001)
		h.CleanupObject(t, files[i])
	}
	sids := make([]string, n)
	errs := make(chan error, n)

	for i := range files {
		go func() {
			sid, err := h.uploadWhole(ctx, h.SourceID, files[i])
			sids[i] = sid // own slot; read only after the receive below
			errs <- err
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Errorf("upload failed: %v", err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	for i, f := range files { // byte-exact, and each session holds only its own content
		h.VerifyCommitted(t, ctx, sids[i], f, 1)
	}
}

// ---------- IT-50 ----------

func TestConcurrentAgentsStayIsolated(t *testing.T) {
	const filesPerAgent = 3
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	agents := []testAgent{
		{id: h.AgentID, sourceID: h.SourceID, cred: h.credential},
		h.newAgent(t, "agent-b"),
		h.newAgent(t, "agent-c"),
	}
	// Every agent uploads the SAME relative paths with different content.
	files := make([][]TestFile, len(agents))
	for a := range agents {
		for i := range filesPerAgent {
			f := NewRandomFile(t, fmt.Sprintf("docs/shared-%d.bin", i), 50_000+a*1_000+i)
			h.CleanupObject(t, f)
			files[a] = append(files[a], f)
		}
	}

	step("nine_concurrent_uploads_from_three_agents", func(t *testing.T) {
		errs := make(chan error, len(agents)*filesPerAgent)
		for a := range agents {
			actx := h.ctxAs(t, agents[a].cred)
			for i := range filesPerAgent {
				go func() {
					_, err := h.uploadWhole(actx, agents[a].sourceID, files[a][i])
					errs <- err
				}()
			}
		}
		for range len(agents) * filesPerAgent {
			if err := <-errs; err != nil {
				t.Errorf("upload failed: %v", err)
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	})

	step("each_agent_owns_exactly_its_own_content", func(t *testing.T) {
		for a := range agents {
			for _, f := range files[a] {
				h.assertCommittedFor(t, ctx, agents[a].sourceID, f)
			}
		}
	})

	step("agents_cannot_touch_each_others_sessions_or_sources", func(t *testing.T) {
		victim := NewRandomFile(t, "docs/victim.bin", 30_000)
		bctx := h.ctxAs(t, agents[1].cred)
		resp, err := h.Client.OpenOrResumeUpload(bctx, openReqFor(agents[1].sourceID, victim), grpc.WaitForReady(true))
		if err != nil {
			t.Fatalf("agent B open: %v", err)
		}
		sidB := resp.GetSessionId()

		actx := h.ctxAs(t, agents[0].cred)
		if _, err := h.SendChunk(actx, sidB, victim, 0, lcChunk); err == nil {
			t.Fatal("agent A wrote a chunk into agent B's session")
		}
		if err := h.Finalize(actx, sidB); err == nil {
			t.Fatal("agent A finalized agent B's session")
		}
		if _, err := h.Client.OpenOrResumeUpload(actx, openReqFor(agents[1].sourceID, victim), grpc.WaitForReady(true)); err == nil {
			t.Fatal("agent A opened an upload under agent B's source")
		}
		s, err := h.DecoratedRepos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID: agents[1].id, SessionID: sidB,
		})
		if err != nil || s.DurableOffset != 0 || s.State != ingestion.UploadStateUploading {
			t.Fatalf("agent B's session was disturbed: %+v, %v", s, err)
		}
	})
}


// ---------- IT-51 ----------

func TestCancelledRequestsReleaseTheirResources(t *testing.T) {
	const limit = 2
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := bpFiles(t, "cancel", limit+1)

	setLimits(h, limit, limit, limit)
	lis := h.StopAndReopen(t)
	g := newGate(h)
	h.blockChunks(g, nil)
	h.startServer(t, lis)

	var sids []string
	var cancel context.CancelFunc
	var held <-chan rpcResult

	step("saturate_with_cancellable_requests", func(t *testing.T) {
		for _, f := range files {
			sids = append(sids, h.OpenUpload(t, ctx, f, 1).GetSessionId())
		}
		var cctx context.Context
		cctx, cancel = context.WithCancel(ctx)
		held = h.fireChunks(cctx, sids[:limit], files[:limit])
		Eventually(t, 10*time.Second, "both requests to be held", func() bool {
			return g.entered.Load() == limit
		})
		_, err := h.SendChunk(ctx, sids[limit], files[limit], 0, len(files[limit].Data))
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("precondition: error = %v, want ResourceExhausted while saturated", err)
		}
	})

	step("cancelling_releases_slots_and_locks", func(t *testing.T) {
		cancel()
		collect(t, held, limit, 10*time.Second) // both calls return
		g.release()                             // later requests are no longer held
		Eventually(t, 15*time.Second, "admission to accept a request again", func() bool {
			_, err := h.SendChunk(ctx, sids[limit], files[limit], 0, len(files[limit].Data))
			return err == nil
		})
	})

	step("cancelled_sessions_are_recoverable_and_immediately_retryable", func(t *testing.T) {
		for i := range limit {
			// The offset commit was interrupted: nothing is acknowledged.
			if got := h.Session(t, sids[i]).DurableOffset; got != 0 {
				t.Fatalf("session %d durable offset = %d, want 0", i, got)
			}
			// The per-session lock is free: the retry is admitted, truncates the tail and commits.
			if _, err := h.SendChunk(ctx, sids[i], files[i], 0, len(files[i].Data)); err != nil {
				t.Fatalf("retry of session %d: %v", i, err)
			}
			h.AssertProgress(t, sids[i], int64(len(files[i].Data)))
		}
		for i, f := range files {
			h.CleanupObject(t, f)
			h.FinishAndVerify(t, ctx, sids[i], f, 1)
		}
	})
}

// ---------- IT-52 ----------

func TestSlowStorageKeepsAdmissionAndResourcesBounded(t *testing.T) {
	const limit, total = 3, 30
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := bpFiles(t, "slow", total)

	setLimits(h, limit, 50, 50)
	lis := h.StopAndReopen(t)
	var inFlight, maxInFlight atomic.Int32
	repo := h.DecoratedRepos.UploadSessions
	real := repo.UploadSessionRepository
	repo.AdvanceOffsetFn = func(c context.Context, p ingestion.AdvanceUploadOffsetParams, now time.Time) error {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for { // track the peak number of chunk operations inside the service
			m := maxInFlight.Load()
			if cur <= m || maxInFlight.CompareAndSwap(m, cur) {
				break
			}
		}
		select { // slow storage
		case <-time.After(300 * time.Millisecond):
		case <-c.Done():
			return c.Err()
		}
		return real.AdvanceOffset(c, p, now)
	}
	h.startServer(t, lis)
	baseline := runtime.NumGoroutine()

	var sids []string
	var rejectedIdx []int

	step("burst_is_admitted_up_to_the_limit_and_the_rest_rejected_fast", func(t *testing.T) {
		for _, f := range files {
			sids = append(sids, h.OpenUpload(t, ctx, f, 1).GetSessionId())
		}
		results := collect(t, h.fireChunks(ctx, sids, files), total, 30*time.Second)
		var rejected []rpcResult
		for _, r := range results {
			switch {
			case r.err == nil:
			case status.Code(r.err) == codes.ResourceExhausted:
				rejected = append(rejected, r)
			default:
				t.Fatalf("request %d: unexpected error %v", r.idx, r.err)
			}
		}
		if len(rejected) == 0 {
			t.Fatal("no request was rejected: the burst did not exceed the limit")
		}
		requireExhausted(t, rejected, 2*time.Second)
		rejectedIdx = idxOf(rejected)
		if peak := maxInFlight.Load(); peak > limit {
			t.Fatalf("peak concurrent chunk operations = %d, limit is %d", peak, limit)
		}
	})

	step("clients_back_off_and_everything_completes_correctly", func(t *testing.T) {
		for _, i := range rejectedIdx {
			if err := retryExhausted(ctx, func() error {
				_, err := h.SendChunk(ctx, sids[i], files[i], 0, len(files[i].Data))
				return err
			}); err != nil {
				t.Fatalf("retry of session %d: %v", i, err)
			}
		}
		for i, f := range files {
			h.CleanupObject(t, f)
			if err := retryExhausted(ctx, func() error { return h.Finalize(ctx, sids[i]) }); err != nil {
				t.Fatalf("finalize %d: %v", i, err)
			}
			h.VerifyCommitted(t, ctx, sids[i], f, 1)
		}
		if peak := maxInFlight.Load(); peak > limit {
			t.Fatalf("peak concurrent chunk operations = %d, limit is %d", peak, limit)
		}
	})

	step("no_goroutine_growth_after_the_load", func(t *testing.T) {
		Eventually(t, 15*time.Second, "goroutines to return near the baseline", func() bool {
			return runtime.NumGoroutine() <= baseline+100
		})
		t.Logf("goroutines: baseline %d, now %d; peak chunk operations %d", baseline, runtime.NumGoroutine(), maxInFlight.Load())
	})
}