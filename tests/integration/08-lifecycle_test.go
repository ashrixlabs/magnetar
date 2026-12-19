package integration

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/server"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

// ---------- helpers ----------

type runningServer struct {
	srv    *server.Server
	runErr <-chan error // Run's return value
	cancel context.CancelFunc
}

// startLifecycleServer starts a server the way the harness does, but hands the
// test Run's return value. lis == nil lets the server bind h.Cfg.GRPC.Address
// itself. closeDB == nil uses the fixture's Close. Call it right after
// h.StopAndReopen, after installing any hooks on the fresh decorators.
func startLifecycleServer(t *testing.T, h *Harness, lis net.Listener, closeDB func() error) *runningServer {
	t.Helper()
	if closeDB == nil {
		closeDB = h.Database.Close
	}
	opts := h.srvOpts
	opts.Listener = lis

	runCtx, cancel := context.WithCancel(context.Background())
	srv, err := server.NewServerWithDependencies(runCtx, h.Cfg, testLogger(), server.Dependencies{
		Repositories: h.DecoratedRepos.Repositories(),
		ObjectStore:  h.ObjectsDec,
		Staging:      h.StagingDec,
		CloseDB:      closeDB,
	}, opts)
	if err != nil {
		cancel()
		t.Fatalf("create server: %v", err)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(runCtx) }()

	h.t.Cleanup(func() { // Shutdown is idempotent: safe after the test already stopped it
		cancel()
		sctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		_ = srv.Shutdown(sctx)
	})
	if lis != nil {
		h.connectClient(t)
	}
	return &runningServer{srv: srv, runErr: runErr, cancel: cancel}
}

func mustShutdown(t *testing.T, srv *server.Server, within time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

// workerCounters counts the periodic calls each background worker makes, so a
// test can see which workers are alive. Install before the server starts.
func (h *Harness) workerCounters() (scans, cleanupPasses, reconcilePasses *atomic.Int32) {
	scans, cleanupPasses, reconcilePasses = new(atomic.Int32), new(atomic.Int32), new(atomic.Int32)
	sessions := h.DecoratedRepos.UploadSessions
	real := sessions.UploadSessionRepository
	sessions.ListStagedFn = func(c context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error) {
		scans.Add(1)
		return real.ListStaged(c, now, limit)
	}
	sessions.ListStagingCleanupCandidatesFn = func(c context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error) {
		if afterID == "" {
			cleanupPasses.Add(1)
		}
		return real.ListStagingCleanupCandidates(c, olderThan, afterID, limit)
	}
	h.ObjectsDec.ListFn = func(c context.Context, token string, limit int32) ([]s3.ObjectInfo, string, error) {
		if token == "" {
			reconcilePasses.Add(1)
		}
		return h.Objects.List(c, token, limit)
	}
	return
}

// fastWorkers makes every background worker tick every 100ms and enables the
// reconciler, which the harness disables by default.
func fastWorkers(h *Harness) {
	h.srvOpts.DisableReconciliation = false
	h.Cfg.Background.CleanupInterval = config.Duration(100 * time.Millisecond)
	h.Cfg.Background.RecoveryInterval = config.Duration(100 * time.Millisecond)
	h.Cfg.Ingestion.PromotionScanInterval = config.Duration(100 * time.Millisecond)
}

func noRunError(t *testing.T, rs *runningServer) {
	t.Helper()
	select {
	case err := <-rs.runErr:
		t.Fatalf("Run returned unexpectedly: %v", err)
	default:
	}
}



// ---------- IT-53 ----------

func TestServerStartsAllWorkersAndWiresDependencies(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/wiring.bin", 50_003)

	fastWorkers(h)
	lis := h.StopAndReopen(t)
	scans, cleanupPasses, reconcilePasses := h.workerCounters()
	rs := startLifecycleServer(t, h, lis, nil)

	step("grpc_serves_and_the_whole_pipeline_is_wired", func(t *testing.T) {
		h.CommitFile(t, ctx, file) // ingestion, staging, repositories, S3 and committer together
	})

	step("every_background_worker_runs_periodically", func(t *testing.T) {
		Eventually(t, 15*time.Second, "scheduler, cleanup and reconciler to each tick several times", func() bool {
			return scans.Load() >= 3 && cleanupPasses.Load() >= 3 && reconcilePasses.Load() >= 3
		})
	})

	step("no_worker_stopped_unexpectedly", func(t *testing.T) {
		Consistently(t, 500*time.Millisecond, "Run stays running", func() bool { return len(rs.runErr) == 0 })
	})
}


// ---------- IT-54 ----------

func TestGRPCBindFailureFailsStartupAndShutdownReleasesResources(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)

	busy, err := net.Listen("tcp", "127.0.0.1:0") // occupy a port so binding fails
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer busy.Close()
	h.Cfg.GRPC.Address = busy.Addr().String()

	h.StopAndReopen(t)
	var dbCloses, stagingCloses atomic.Int32
	realStaging := h.StagingDec.Storage
	h.StagingDec.CloseFn = func() error { stagingCloses.Add(1); return realStaging.Close() }
	rs := startLifecycleServer(t, h, nil, func() error { dbCloses.Add(1); return h.Database.Close() })

	select {
	case err := <-rs.runErr:
		if err == nil || !strings.Contains(err.Error(), "listen grpc") {
			t.Fatalf("Run error = %v, want a \"listen grpc\" failure", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not fail although the gRPC address is already in use")
	}

	// The documented contract: after a failed Run the caller shuts down, and
	// everything initialized is released.
	_ = ctx
	mustShutdown(t, rs.srv, 20*time.Second)
	if dbCloses.Load() != 1 || stagingCloses.Load() != 1 {
		t.Fatalf("database closed %d times, staging %d times; want 1 and 1", dbCloses.Load(), stagingCloses.Load())
	}
}

// ---------- IT-55 (a): unexpected termination is fatal ----------

func TestUnexpectedSchedulerTerminationStopsTheServer(t *testing.T) {
	h := NewHarness(t)
	lis := h.StopAndReopen(t)
	h.DecoratedRepos.UploadSessions.ListStagedFn = func(context.Context, time.Time, int) ([]ingestion.UploadSession, error) {
		// The scheduler reads this as "the promotion service is closed" and returns.
		return nil, ingestion.ErrPromotionClosed
	}
	rs := startLifecycleServer(t, h, lis, nil)

	select {
	case err := <-rs.runErr:
		if err == nil || !strings.Contains(err.Error(), "upload commit scheduler stopped unexpectedly") {
			t.Fatalf("Run error = %v, want \"upload commit scheduler stopped unexpectedly\"", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the server kept running although its promotion scheduler terminated")
	}
	mustShutdown(t, rs.srv, 20*time.Second) // the supervisor's next step must work
}



// ---------- IT-55 (b): operational errors are not ----------

func TestOperationalWorkerErrorsDoNotStopTheServer(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)

	h.Cfg.Background.CleanupInterval = config.Duration(100 * time.Millisecond)
	lis := h.StopAndReopen(t)

	var scanMode atomic.Int32 // 0 healthy, 1 error, 2 panic once
	var scanCalls, cleanupCalls atomic.Int32
	var failCleanup, panicked atomic.Bool
	sessions := h.DecoratedRepos.UploadSessions
	real := sessions.UploadSessionRepository
	sessions.ListStagedFn = func(c context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error) {
		scanCalls.Add(1)
		switch scanMode.Load() {
		case 1:
			return nil, errInjected
		case 2:
			if panicked.CompareAndSwap(false, true) {
				panic("injected scan panic")
			}
		}
		return real.ListStaged(c, now, limit)
	}
	sessions.ListStagingCleanupCandidatesFn = func(c context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error) {
		cleanupCalls.Add(1)
		if failCleanup.Load() {
			return nil, errInjected
		}
		return real.ListStagingCleanupCandidates(c, olderThan, afterID, limit)
	}
	rs := startLifecycleServer(t, h, lis, nil)

	serving := func(t *testing.T, f TestFile) {
		t.Helper()
		if h.OpenUpload(t, ctx, f, 1).GetSessionId() == "" {
			t.Fatal("server stopped serving")
		}
	}

	step("scheduler_errors_are_logged_and_retried", func(t *testing.T) {
		scanMode.Store(1)
		start := scanCalls.Load()
		Eventually(t, 20*time.Second, "the scheduler to keep retrying", func() bool { return scanCalls.Load() >= start+2 })
		noRunError(t, rs)
		serving(t, NewRandomFile(t, "docs/op-1.bin", 1_000))
	})

	step("a_scheduler_panic_is_contained", func(t *testing.T) {
		scanMode.Store(2)
		Eventually(t, 20*time.Second, "the injected panic to fire", panicked.Load)
		scanMode.Store(0)
		start := scanCalls.Load()
		Eventually(t, 20*time.Second, "the scheduler to resume scanning after the panic", func() bool { return scanCalls.Load() >= start+2 })
		noRunError(t, rs)
		serving(t, NewRandomFile(t, "docs/op-2.bin", 1_000))
	})

	step("cleanup_errors_are_logged_and_the_worker_keeps_ticking", func(t *testing.T) {
		failCleanup.Store(true)
		start := cleanupCalls.Load()
		Eventually(t, 10*time.Second, "cleanup to keep ticking despite errors", func() bool { return cleanupCalls.Load() >= start+3 })
		noRunError(t, rs)
		serving(t, NewRandomFile(t, "docs/op-3.bin", 1_000))
	})
}


// ---------- IT-56 ----------

func TestGracefulShutdownDuringActiveUploadDrainsAndKeepsStateRecoverable(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/shutdown-upload.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	setLimits(h, 10, 10, 10)
	lis := h.StopAndReopen(t)
	g := newGate(h)
	h.blockChunks(g, func(p ingestion.AdvanceUploadOffsetParams) bool { return p.NewOffset == 3*lcChunk })
	rs := startLifecycleServer(t, h, lis, nil)

	held := make(chan error, 1)
	shutdownDone := make(chan error, 1)

	step("hold_the_third_chunk_inside_the_service", func(t *testing.T) {
		sid = h.OpenUpload(t, ctx, file, 1).GetSessionId()
		h.UploadRange(t, ctx, sid, file, 0, 2*lcChunk)
		go func() {
			_, err := h.SendChunk(ctx, sid, file, 2*lcChunk, 3*lcChunk)
			held <- err
		}()
		Eventually(t, 10*time.Second, "the chunk to be held", func() bool { return g.entered.Load() == 1 })
	})

	step("shutdown_waits_for_the_in_flight_request_and_refuses_new_ones", func(t *testing.T) {
		go func() {
			sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			shutdownDone <- rs.srv.Shutdown(sctx)
		}()
		Consistently(t, 600*time.Millisecond, "shutdown waits while a request is in flight", func() bool {
			return len(shutdownDone) == 0 && len(held) == 0
		})
		probe := NewRandomFile(t, "docs/during-shutdown.bin", 1_000)
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if _, err := h.Client.OpenOrResumeUpload(pctx, openReqFor(h.SourceID, probe)); err == nil { // no WaitForReady
			t.Fatal("a new request was accepted while the server was draining")
		}
	})

	step("the_in_flight_request_completes_then_shutdown_finishes", func(t *testing.T) {
		g.release()
		if err := <-held; err != nil {
			t.Fatalf("in-flight chunk failed during graceful shutdown: %v", err)
		}
		select {
		case err := <-shutdownDone:
			if err != nil {
				t.Fatalf("shutdown: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("shutdown did not finish after the in-flight request completed")
		}
	})

	step("acknowledged_bytes_are_durable_and_the_upload_resumes", func(t *testing.T) {
		h.startServer(t, h.StopAndReopen(t))
		h.AssertProgress(t, sid, 3*lcChunk)
		resp := h.OpenUpload(t, ctx, file, 1)
		if int64(resp.GetDurableOffset()) != 3*lcChunk {
			t.Fatalf("resume offset = %d, want %d", resp.GetDurableOffset(), 3*lcChunk)
		}
		h.UploadRange(t, ctx, sid, file, 3*lcChunk, len(file.Data))
		h.FinishAndVerify(t, ctx, sid, file, 1)
	})
}


// ---------- IT-57 ----------

func TestShutdownDuringActivePromotionDoesNotCloseResourcesInUse(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/shutdown-promo.bin", 100_003)
	h.CleanupObject(t, file)
	var sid string

	h.Cfg.Ingestion.PromotionScanInterval = config.Duration(100 * time.Millisecond)
	lis := h.StopAndReopen(t)

	// Record any use of the database or staging AFTER it was closed.
	var dbClosed, stagingClosed atomic.Bool
	var mu sync.Mutex
	var violations []string
	violate := func(what string) { mu.Lock(); violations = append(violations, what); mu.Unlock() }

	realStaging := h.StagingDec.Storage
	h.StagingDec.CloseFn = func() error { stagingClosed.Store(true); return realStaging.Close() }
	h.StagingDec.OpenFn = func(id string) (staging.File, error) {
		if stagingClosed.Load() {
			violate("staging Open after Close")
		}
		return realStaging.Open(id)
	}
	sessions := h.DecoratedRepos.UploadSessions
	realSessions := sessions.UploadSessionRepository
	sessions.ListStagedFn = func(c context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error) {
		if dbClosed.Load() {
			violate("ListStaged after the database closed")
		}
		return realSessions.ListStaged(c, now, limit)
	}
	// STAGED is durable but the agent sees an error, so the scheduler (not an RPC) promotes.
	sessions.MarkStagedFn = func(c context.Context, p ingestion.MarkUploadStagedParams, now time.Time) error {
		if err := realSessions.MarkStaged(c, p, now); err != nil {
			return err
		}
		return errInjected
	}
	versions := h.DecoratedRepos.Versions
	realVersions := versions.IngestedVersionRepository
	versions.CommitFn = func(c context.Context, p ingestion.CommitVersionParams) error {
		if dbClosed.Load() {
			violate("version Commit after the database closed")
		}
		return realVersions.Commit(c, p)
	}

	// Hold the promotion inside the worker, at the S3 upload.
	g := newGate(h)
	h.ObjectsDec.PutFn = func(c context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error) {
		if err := g.wait(c); err != nil {
			return s3.ObjectInfo{}, err
		}
		return h.Objects.Put(c, key, body, size, hash)
	}
	rs := startLifecycleServer(t, h, lis, func() error { dbClosed.Store(true); return h.Database.Close() })

	step("a_promotion_is_held_inside_a_worker", func(t *testing.T) {
		sid = h.UploadAll(t, ctx, file)
		if err := h.Finalize(ctx, sid); err == nil {
			t.Fatal("finalize reported success")
		}
		Eventually(t, 10*time.Second, "the scheduler to start promoting", func() bool { return g.entered.Load() >= 1 })
	})

	step("shutdown_stops_the_worker_before_closing_anything", func(t *testing.T) {
		mustShutdown(t, rs.srv, 20*time.Second)
		if !dbClosed.Load() || !stagingClosed.Load() {
			t.Fatalf("database closed = %v, staging closed = %v; both should be closed", dbClosed.Load(), stagingClosed.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(violations) > 0 {
			t.Fatalf("resources were used after being closed: %v", violations)
		}
	})

	step("the_interrupted_promotion_is_recoverable", func(t *testing.T) {
		g.release()
		h.startServer(t, h.StopAndReopen(t))
		Eventually(t, 30*time.Second, "the interrupted promotion to complete after restart", func() bool {
			return h.Session(t, sid).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, sid, file, 1)
	})
}


// ---------- IT-58 ----------

func TestRestartRediscoversPersistedWork(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	stagedF := NewRandomFile(t, "docs/persist-staged.bin", 50_003)
	activeF := NewRandomFile(t, "docs/persist-active.bin", 100_003)
	h.CleanupObject(t, stagedF)
	h.CleanupObject(t, activeF)
	var stagedSID, activeSID string

	lis := h.StopAndReopen(t)
	down := h.InstallS3Switch() // installed while nothing is running
	down.Store(true)
	rs := startLifecycleServer(t, h, lis, nil)

	step("leave_a_staged_session_and_an_active_upload_behind", func(t *testing.T) {
		stagedSID = h.UploadAll(t, ctx, stagedF)
		if err := h.Finalize(ctx, stagedSID); err == nil {
			t.Fatal("finalize succeeded while S3 was down")
		}
		h.AssertStaged(t, stagedSID, "")
		activeSID = h.OpenUpload(t, ctx, activeF, 1).GetSessionId()
		h.UploadRange(t, ctx, activeSID, activeF, 0, 2*lcChunk)
	})

	step("graceful_shutdown_then_restart", func(t *testing.T) {
		mustShutdown(t, rs.srv, 30*time.Second)
		down.Store(false)
		h.startServer(t, h.StopAndReopen(t))
	})

	step("staged_work_is_rediscovered_and_promoted", func(t *testing.T) {
		Eventually(t, 40*time.Second, "the staged session to reach COMMITTED", func() bool {
			return h.Session(t, stagedSID).State == ingestion.UploadStateCommitted
		})
		h.VerifyCommitted(t, ctx, stagedSID, stagedF, 1)
	})

	step("the_active_upload_resumes_where_it_stopped", func(t *testing.T) {
		h.AssertProgress(t, activeSID, 2*lcChunk)
		h.UploadRange(t, ctx, activeSID, activeF, 2*lcChunk, len(activeF.Data))
		h.FinishAndVerify(t, ctx, activeSID, activeF, 1)
	})
}

// ---------- IT-59 ----------

func TestContextCancellationStopsIdleWorkersCleanly(t *testing.T) {
	h := NewHarness(t)
	step := stepper(t)

	fastWorkers(h)
	lis := h.StopAndReopen(t)
	scans, cleanupPasses, reconcilePasses := h.workerCounters()
	rs := startLifecycleServer(t, h, lis, nil)

	step("idle_workers_are_running", func(t *testing.T) {
		Eventually(t, 15*time.Second, "all workers to tick", func() bool {
			return scans.Load() >= 3 && cleanupPasses.Load() >= 3 && reconcilePasses.Load() >= 3
		})
	})

	step("cancelling_the_context_makes_run_return_cleanly", func(t *testing.T) {
		rs.cancel()
		select {
		case err := <-rs.runErr:
			if err != nil {
				t.Fatalf("Run returned %v after cancellation, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after its context was cancelled")
		}
	})

	step("no_worker_runs_after_run_returned", func(t *testing.T) {
		// Run waits for every worker, so these counts must now be frozen.
		s, c, r := scans.Load(), cleanupPasses.Load(), reconcilePasses.Load()
		time.Sleep(700 * time.Millisecond) // seven worker intervals
		if scans.Load() != s || cleanupPasses.Load() != c || reconcilePasses.Load() != r {
			t.Fatalf("a worker kept running after Run returned: scans %d->%d, cleanup %d->%d, reconcile %d->%d",
				s, scans.Load(), c, cleanupPasses.Load(), r, reconcilePasses.Load())
		}
	})

	step("shutdown_completes", func(t *testing.T) { mustShutdown(t, rs.srv, 20*time.Second) })
}



