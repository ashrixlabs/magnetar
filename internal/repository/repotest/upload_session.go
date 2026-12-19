package repotest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/google/uuid"
)

type uploadTestFixture struct {
	agentID  string
	sourceID string
}

func newUploadTestFixture(
	t *testing.T,
	ctx context.Context,
	h *SharedRepoForDBBackends,
) *uploadTestFixture {
	t.Helper()

	if h.DeleteUploadTestAgentData == nil {
		t.Fatal("test harness does not provide DeleteUploadTestAgentData")
	}
	repos := h.Repos

	agentID := uuid.New().String()
	var verifier [32]byte
	if _, err := rand.Read(verifier[:]); err != nil {
		t.Fatalf("generate agent verifier: %v", err)
	}

	_, err := repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:                  agentID,
		Name:                "upload-integration-test",
		CredentialExpiresAt: time.Now().Add(2 * time.Hour),
	}, verifier[:])
	if err != nil {
		t.Fatalf("create test agent: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := h.DeleteUploadTestAgentData(cleanupCtx, agentID); err != nil {
			t.Errorf("delete upload test data: %v", err)
		}
	})

	sourceID := uuid.New().String()

	err = repos.Sources.Create(ctx, agent.CreateSourceParams{
		ID:              sourceID,
		AgentID:         agentID,
		Name:            "upload-test-source",
		RootPathLabel:   "/data",
		ScanIntervalSec: 300,
		MaxFileBytes:    10737418240,
	})
	if err != nil {
		t.Fatalf("create test source: %v", err)
	}

	return &uploadTestFixture{
		agentID:  agentID,
		sourceID: sourceID,
	}
}

func createUploadTestSession(t *testing.T, repos *factory.Repositories, f *uploadTestFixture) ingestion.UploadSession {
	t.Helper()

	now := time.Now().UTC()
	content := "upload test content " + uuid.NewString()

	result, err := repos.UploadSessions.InitUpload(
		context.Background(),
		uploadTestRequest(
			f.agentID,
			f.sourceID,
			1,
			content,
		),
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("InitUpload: %v", err)
	}

	if result.Session == nil {
		t.Fatal("expected upload session")
	}

	return *result.Session
}

func uploadTestHash(content string) []byte {
	sum := sha256.Sum256([]byte(content))
	return sum[:]
}

func uploadTestRequest(
	agentID, sourceID string,
	generation int64,
	content string,
) ingestion.InitUploadRequest {
	return ingestion.InitUploadRequest{
		AgentID:               agentID,
		SourceID:              sourceID,
		RelativePath:          "documents/report.pdf",
		ObservationGeneration: generation,
		ExpectedSize:          int64(len(content)),
		ExpectedSHA256:        uploadTestHash(content),
		SourceMtimeNS:         100,
		SourceCtimeNS:         200,
	}
}

func runUploadSessionSuite(t *testing.T, sharedRepo func(t *testing.T) *SharedRepoForDBBackends) {
	t.Run("UploadRepo_InitUpload_CreatesNewSession", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		req := uploadTestRequest(f.agentID, f.sourceID, 1, "initial file content")

		result, err := h.Repos.UploadSessions.InitUpload(
			ctx,
			req,
			now,
			30*time.Minute,
		)
		if err != nil {
			t.Fatalf("InitUpload: %v", err)
		}

		if result.Disposition != ingestion.InitUploadNewSession {
			t.Fatalf("disposition = %v, want NEW_SESSION", result.Disposition)
		}
		if result.Session == nil {
			t.Fatal("expected upload session")
		}

		session := result.Session

		if session.ID == "" {
			t.Fatal("session ID must not be nil")
		}
		if session.AgentID != f.agentID {
			t.Fatalf("agent ID = %s, want %s", session.AgentID, f.agentID)
		}
		if session.SourceID != f.sourceID {
			t.Fatalf("source ID = %s, want %s", session.SourceID, f.sourceID)
		}
		if session.ObservationGeneration != 1 {
			t.Fatalf("generation = %d, want 1", session.ObservationGeneration)
		}
		if session.DurableOffset != 0 {
			t.Fatalf("durable offset = %d, want 0", session.DurableOffset)
		}
		if session.State != ingestion.UploadStateUploading {
			t.Fatalf("state = %s, want UPLOADING", session.State)
		}
		if session.StagingKey != "staging/"+session.ID {
			t.Fatalf("unexpected staging key: %s", session.StagingKey)
		}
		if !session.ExpiresAt.Equal(now.Add(30 * time.Minute)) {
			t.Fatalf("expiry = %v, want %v", session.ExpiresAt, now.Add(30*time.Minute))
		}
	})

	t.Run("UploadRepo_InitUpload_ExactRetryResumesSession", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		req := uploadTestRequest(f.agentID, f.sourceID, 1, "same content")

		first, err := h.Repos.UploadSessions.InitUpload(
			ctx, req, now, 30*time.Minute,
		)
		if err != nil {
			t.Fatalf("first InitUpload: %v", err)
		}

		const durableOffset int64 = 4

		// Update session
		err = h.UpdateUploadSession(ctx, first.Session.ID, int(durableOffset))

		if err != nil {
			t.Fatalf("set durable offset: %v", err)
		}

		retry, err := h.Repos.UploadSessions.InitUpload(
			ctx, req, now.Add(time.Minute), 30*time.Minute,
		)
		if err != nil {
			t.Fatalf("retry InitUpload: %v", err)
		}

		if retry.Disposition != ingestion.InitUploadResumedSession {
			t.Fatalf("disposition = %v, want RESUMED_SESSION", retry.Disposition)
		}
		if retry.Session == nil {
			t.Fatal("expected resumed session")
		}
		if retry.Session.ID != first.Session.ID {
			t.Fatalf("session ID changed: got %s, want %s",
				retry.Session.ID, first.Session.ID)
		}
		if retry.Session.DurableOffset != durableOffset {
			t.Fatalf("durable offset = %d, want %d",
				retry.Session.DurableOffset, durableOffset)
		}
	})

	t.Run("UploadRepo_InitUpload_SameGenerationDifferentMetadataConflicts", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		firstReq := uploadTestRequest(f.agentID, f.sourceID, 1, "original content")

		_, err := h.Repos.UploadSessions.InitUpload(
			ctx, firstReq, now, 30*time.Minute,
		)
		if err != nil {
			t.Fatalf("first InitUpload: %v", err)
		}

		tests := []struct {
			name   string
			mutate func(*ingestion.InitUploadRequest)
		}{
			{
				name: "different content hash",
				mutate: func(req *ingestion.InitUploadRequest) {
					*req = uploadTestRequest(f.agentID, f.sourceID, 1, "modified content")
				},
			},
			{
				name: "different size with same hash",
				mutate: func(req *ingestion.InitUploadRequest) {
					req.ExpectedSize++
				},
			},
			{
				name: "different mtime",
				mutate: func(req *ingestion.InitUploadRequest) {
					req.SourceMtimeNS++
				},
			},
			{
				name: "different ctime",
				mutate: func(req *ingestion.InitUploadRequest) {
					req.SourceCtimeNS++
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				req := firstReq
				req.ExpectedSHA256 = append([]byte(nil), firstReq.ExpectedSHA256...)
				tt.mutate(&req)

				_, err := h.Repos.UploadSessions.InitUpload(
					ctx,
					req,
					now.Add(time.Second),
					30*time.Minute,
				)

				if !errors.Is(err, ingestion.ErrUploadObservationConflict) {
					t.Fatalf("expected observation conflict, got %v", err)
				}
			})
		}
	})

	t.Run("UploadRepo_InitUpload_RejectsStaleGeneration", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		_, err := h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 5, "newer content"),
			now,
			30*time.Minute,
		)
		if err != nil {
			t.Fatalf("create generation 5: %v", err)
		}

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 4, "older content"),
			now.Add(time.Second),
			30*time.Minute,
		)

		if !errors.Is(err, ingestion.ErrStaleUploadObservation) {
			t.Fatalf("expected stale observation, got %v", err)
		}
	})

	t.Run("UploadRepo_InitUpload_AllowsGenerationGap", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		first, err := h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 1, "first content"),
			now,
			30*time.Minute,
		)
		if err != nil {
			t.Fatalf("generation 1: %v", err)
		}

		second, err := h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 10, "different content"),
			now.Add(time.Second),
			30*time.Minute,
		)
		if err != nil {
			t.Fatalf("generation 10: %v", err)
		}

		if second.Disposition != ingestion.InitUploadNewSession {
			t.Fatalf("disposition = %v, want NEW_SESSION", second.Disposition)
		}
		if second.Session.ID == first.Session.ID {
			t.Fatal("new content should create a new session")
		}

		row, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: first.Session.ID,
		})
		if err != nil {
			t.Fatalf("load old session state: %v", err)
		}

		if string(row.State) != string(ingestion.UploadStateSuperseded) {
			t.Fatalf("old session state = %s, want SUPERSEDED", row.State)
		}
	})

	t.Run("UploadRepo_InitUpload_NewGenerationSameContentPreservesOffset", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()
		req1 := uploadTestRequest(f.agentID, f.sourceID, 1, "same file bytes")
		first, err := h.Repos.UploadSessions.InitUpload(
			ctx, req1, now, 30*time.Minute,
		)
		if err != nil {
			t.Fatalf("generation 1: %v", err)
		}

		const durableOffset int64 = 6

		// Update session
		err = h.UpdateUploadSession(ctx, first.Session.ID, int(durableOffset))

		if err != nil {
			t.Fatalf("set durable offset: %v", err)
		}

		req2 := req1
		req2.ObservationGeneration = 2
		req2.SourceMtimeNS++
		req2.SourceCtimeNS++

		second, err := h.Repos.UploadSessions.InitUpload(
			ctx,
			req2,
			now.Add(time.Minute),
			30*time.Minute,
		)
		if err != nil {
			t.Fatalf("generation 2: %v", err)
		}

		if second.Disposition != ingestion.InitUploadResumedSession {
			t.Fatalf("disposition = %v, want RESUMED_SESSION", second.Disposition)
		}
		if second.Session.ID != first.Session.ID {
			t.Fatalf("session ID changed: got %s, want %s",
				second.Session.ID, first.Session.ID)
		}
		if second.Session.ObservationGeneration != 2 {
			t.Fatalf("generation = %d, want 2",
				second.Session.ObservationGeneration)
		}
		if second.Session.DurableOffset != durableOffset {
			t.Fatalf("offset = %d, want %d",
				second.Session.DurableOffset, durableOffset)
		}
		if second.Session.SourceMTimeNs != req2.SourceMtimeNS {
			t.Fatalf("mtime = %d, want %d",
				second.Session.SourceMTimeNs, req2.SourceMtimeNS)
		}

	})

	t.Run("UploadRepo_InitUpload_ExpiredSessionIsNotResumed", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()
		req := uploadTestRequest(f.agentID, f.sourceID, 1, "content")
		first, err := h.Repos.UploadSessions.InitUpload(
			ctx, req, now, time.Minute,
		)
		if err != nil {
			t.Fatalf("first InitUpload: %v", err)
		}

		expiredAt := now.Add(2 * time.Minute)

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx, req, expiredAt, time.Minute,
		)
		if !errors.Is(err, ingestion.ErrUploadSessionExpired) {
			t.Fatalf("expected expired-session error, got %v", err)
		}
		row, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: first.Session.ID,
		})
		if err != nil {
			t.Fatalf("load old session state: %v", err)
		}

		if string(row.State) != string(ingestion.UploadStateExpired) {
			t.Fatalf("state = %s, want EXPIRED", row.State)
		}
	})

	t.Run("UploadRepo_InitUpload_RejectsDisabledSource", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		err := h.Repos.Sources.ToggleEnabled(ctx, f.sourceID, false)

		if err != nil {
			t.Fatalf("disable source: %v", err)
		}

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 1, "content"),
			time.Now().UTC(),
			30*time.Minute,
		)
		if !errors.Is(err, ingestion.ErrSourceDisabled) {
			t.Fatalf("expected source disabled, got %v", err)
		}
	})

	t.Run("UploadRepo_InitUpload_RejectsUnknownOrForeignSource", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		var verifier [32]byte
		if _, err := rand.Read(verifier[:]); err != nil {
			t.Fatalf("generate verifier: %v", err)
		}
		otherAgentID := uuid.NewString()
		_, err := h.Repos.Agents.Create(ctx, agent.CreateAgentParams{
			ID:   otherAgentID,
			Name: "different-agent",
		}, verifier[:])
		if err != nil {
			t.Fatalf("create second agent: %v", err)
		}
		t.Cleanup(func() {
			if err := h.DeleteUploadTestAgentData(context.Background(), otherAgentID); err != nil {
				t.Errorf("delete foreign-source test data: %v", err)
			}
		})

		foreignSourceID := uuid.NewString()
		err = h.Repos.Sources.Create(ctx, agent.CreateSourceParams{
			ID:              foreignSourceID,
			AgentID:         otherAgentID,
			Name:            "foreign-source",
			RootPathLabel:   "/foreign",
			ScanIntervalSec: 300,
			MaxFileBytes:    1 << 30,
		})
		if err != nil {
			t.Fatalf("create foreign source: %v", err)
		}

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(uuid.NewString(), f.sourceID, 1, "unknown agent"),
			time.Now().UTC(),
			30*time.Minute,
		)

		if !errors.Is(err, ingestion.ErrSourceNotFound) {
			t.Fatalf("expected source not found, got %v", err)
		}

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, foreignSourceID, 1, "foreign source"),
			time.Now().UTC(),
			30*time.Minute,
		)
		if !errors.Is(err, ingestion.ErrSourceNotFound) {
			t.Fatalf("foreign source error=%v, want ErrSourceNotFound", err)
		}
	})

	t.Run("UploadRepo_InitUpload_RejectsFileAboveSourceLimit", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		err := h.SetSourceMaxFileByte(ctx, f.sourceID, 10)
		if err != nil {
			t.Fatalf("set source size limit: %v", err)
		}

		_, err = h.Repos.UploadSessions.InitUpload(
			ctx,
			uploadTestRequest(f.agentID, f.sourceID, 1, "this content is too large"),
			time.Now().UTC(),
			30*time.Minute,
		)

		if !errors.Is(err, ingestion.ErrSourceFileTooLarge) {
			t.Fatalf("expected file too large, got %v", err)
		}
	})

	t.Run("UploadRepo_InitUpload_DeduplicatesCommittedContentAndCreatesVersion", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)
		if err := h.Repos.Versions.Commit(ctx, data.params); err != nil {
			t.Fatalf("commit original content: %v", err)
		}

		exactRetry := ingestion.InitUploadRequest{
			AgentID:               data.session.AgentID,
			SourceID:              data.session.SourceID,
			RelativePath:          data.session.RelativePath,
			ObservationGeneration: data.session.ObservationGeneration,
			ExpectedSize:          data.session.ExpectedSize,
			ExpectedSHA256:        append([]byte(nil), data.session.ExpectedSHA256...),
			SourceMtimeNS:         data.session.SourceMTimeNs,
			SourceCtimeNS:         data.session.SourceCTimeNs,
		}
		retry, err := h.Repos.UploadSessions.InitUpload(ctx, exactRetry, time.Now().UTC(), time.Hour)
		if err != nil {
			t.Fatalf("retry committed observation: %v", err)
		}
		if retry.Disposition != ingestion.InitUploadAlreadyCommitted || retry.Session != nil || retry.VersionID == nil {
			t.Fatalf("committed retry result=%+v, want existing version without a session", retry)
		}
		committed, err := h.Repos.Versions.GetLatest(ctx, exactRetry.SourceID, exactRetry.RelativePath)
		if err != nil {
			t.Fatalf("load committed version: %v", err)
		}
		if *retry.VersionID != committed.ID {
			t.Fatalf("retry version=%s, want existing version %s", *retry.VersionID, committed.ID)
		}

		req := ingestion.InitUploadRequest{
			AgentID:               data.session.AgentID,
			SourceID:              data.session.SourceID,
			RelativePath:          data.session.RelativePath,
			ObservationGeneration: data.session.ObservationGeneration + 1,
			ExpectedSize:          data.session.ExpectedSize,
			ExpectedSHA256:        append([]byte(nil), data.session.ExpectedSHA256...),
			SourceMtimeNS:         data.session.SourceMTimeNs + 1,
			SourceCtimeNS:         data.session.SourceCTimeNs + 1,
		}
		result, err := h.Repos.UploadSessions.InitUpload(ctx, req, time.Now().UTC(), time.Hour)
		if err != nil {
			t.Fatalf("initialize duplicate content: %v", err)
		}
		if result.Disposition != ingestion.InitUploadCommittedDeduplicated {
			t.Fatalf("disposition=%v, want committed deduplication", result.Disposition)
		}
		if result.Session != nil || result.VersionID == nil {
			t.Fatalf("deduplicated result=%+v, want version without an upload session", result)
		}

		versions, err := h.Repos.Versions.ListByPath(ctx, req.SourceID, req.RelativePath, 10)
		if err != nil {
			t.Fatalf("list versions: %v", err)
		}
		if len(versions) != 2 {
			t.Fatalf("version count=%d, want original and deduplicated version", len(versions))
		}
		found := false
		for _, version := range versions {
			if version.ID == *result.VersionID &&
				version.ObservationGeneration == req.ObservationGeneration &&
				version.SizeBytes == req.ExpectedSize {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("deduplicated version %s missing from ledger", *result.VersionID)
		}
	})

	t.Run("UploadRepo_InitUpload_DoesNotReuseStagedOrTerminalSession", func(t *testing.T) {
		states := []ingestion.UploadState{
			ingestion.UploadStateStaged,
			ingestion.UploadStateExpired,
			ingestion.UploadStateSuperseded,
			ingestion.UploadStateRejected,
		}
		for _, state := range states {
			t.Run(string(state), func(t *testing.T) {
				h := sharedRepo(t)
				ctx := context.Background()
				f := newUploadTestFixture(t, ctx, h)
				req := uploadTestRequest(f.agentID, f.sourceID, 1, "terminal-session-content")
				created, err := h.Repos.UploadSessions.InitUpload(ctx, req, time.Now().UTC(), time.Hour)
				if err != nil {
					t.Fatalf("create upload session: %v", err)
				}
				if created.Session == nil {
					t.Fatal("expected upload session")
				}
				if state == ingestion.UploadStateStaged {
					if err := h.sharedUpdateOffset(ctx, created.Session.ID, int(created.Session.ExpectedSize)); err != nil {
						t.Fatalf("set complete offset: %v", err)
					}
					if err := h.Repos.UploadSessions.MarkStaged(ctx, ingestion.MarkUploadStagedParams{
						AgentID:        f.agentID,
						SessionID:      created.Session.ID,
						ExpectedSHA256: created.Session.ExpectedSHA256,
					}, time.Now().UTC()); err != nil {
						t.Fatalf("mark session staged: %v", err)
					}
				} else if err := h.UpdateUploadSessionState(ctx, created.Session.ID, string(state)); err != nil {
					t.Fatalf("set session state %s: %v", state, err)
				}

				_, err = h.Repos.UploadSessions.InitUpload(ctx, req, time.Now().UTC(), time.Hour)
				if !errors.Is(err, ingestion.ErrUploadObservationConflict) {
					t.Fatalf("error=%v, want observation conflict for %s session", err, state)
				}
			})
		}
	})

	t.Run("UploadRepo_InitUpload_ConcurrentExactRetriesCreateOneSession", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		now := time.Now().UTC()

		req := uploadTestRequest(f.agentID, f.sourceID, 1, "concurrent content")

		const workers = 8

		results := make([]ingestion.InitUploadResult, workers)
		errs := make([]error, workers)

		var wg sync.WaitGroup
		wg.Add(workers)

		for i := 0; i < workers; i++ {
			go func(i int) {
				defer wg.Done()

				results[i], errs[i] = h.Repos.UploadSessions.InitUpload(
					ctx,
					req,
					now,
					30*time.Minute,
				)
			}(i)
		}

		wg.Wait()

		var sessionID string

		for i := range results {
			if errs[i] != nil {
				t.Fatalf("worker %d: %v", i, errs[i])
			}
			if results[i].Session == nil {
				t.Fatalf("worker %d: expected session", i)
			}

			if sessionID == "" {
				sessionID = results[i].Session.ID
			} else if results[i].Session.ID != sessionID {
				t.Fatalf("worker %d returned session %s, want %s",
					i, results[i].Session.ID, sessionID)
			}
		}
		count := h.CountUploadSessionState(ctx, f.sourceID, req.RelativePath, "UPLOADING")

		if count != 1 {
			t.Fatalf("active session count = %d, want 1", count)
		}
	})

	t.Run("UploadRepo_InitUpload_ConcurrentGenerationsDoNotCreateMultipleActiveSessions", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		now := time.Now().UTC()

		const workers = 6

		var wg sync.WaitGroup
		errs := make([]error, workers)

		wg.Add(workers)

		for i := 0; i < workers; i++ {
			generation := int64(i + 1)

			go func(i int, generation int64) {
				defer wg.Done()

				req := uploadTestRequest(
					f.agentID,
					f.sourceID,
					generation,
					fmt.Sprintf("content-generation-%d", generation),
				)

				_, errs[i] = h.Repos.UploadSessions.InitUpload(
					ctx,
					req,
					now,
					30*time.Minute,
				)
			}(i, generation)
		}

		wg.Wait()

		for i, err := range errs {
			if err != nil && !errors.Is(err, ingestion.ErrStaleUploadObservation) {
				t.Fatalf("worker %d: unexpected error: %v", i, err)
			}
		}
		activeCount := h.CountUploadSessionState(ctx, f.sourceID, "documents/report.pdf", "UPLOADING")
		if activeCount != 1 {
			t.Fatalf("active session count = %d, want 1", activeCount)
		}
		maxGeneration := h.MaxObservationGenSession(ctx, f.sourceID, "documents/report.pdf")
		if maxGeneration != workers {
			t.Fatalf("max generation = %d, want %d", maxGeneration, workers)
		}
	})

	t.Run("UploadSessionRepo_GetForUpload", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)

		session := createUploadTestSession(t, h.Repos, f)
		got, err := h.Repos.UploadSessions.GetForUpload(
			context.Background(),
			ingestion.GetUploadSessionParams{
				AgentID:   f.agentID,
				SessionID: session.ID,
			},
		)
		if err != nil {
			t.Fatalf("GetForUpload: %v", err)
		}

		if got.ID != session.ID {
			t.Fatalf("session ID = %q, want %q", got.ID, session.ID)
		}

		if got.AgentID != f.agentID {
			t.Fatalf("agent ID = %q, want %q", got.AgentID, f.agentID)
		}

		if got.DurableOffset != 0 {
			t.Fatalf("durable offset = %d, want 0", got.DurableOffset)
		}

		if got.State != ingestion.UploadStateUploading {
			t.Fatalf("state = %q, want UPLOADING", got.State)
		}
	})

	t.Run("UploadSessionRepo_GetForUpload_RejectsOtherAgent", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		_, err := h.Repos.UploadSessions.GetForUpload(
			context.Background(),
			ingestion.GetUploadSessionParams{
				AgentID:   "00000000-0000-4000-8000-000000000001",
				SessionID: session.ID,
			},
		)

		if !errors.Is(err, ingestion.ErrUploadSessionNotFound) {
			t.Fatalf("error = %v, want ErrUploadSessionNotFound", err)
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)

		now := time.Now().UTC()

		err := h.Repos.UploadSessions.AdvanceOffset(
			context.Background(),
			ingestion.AdvanceUploadOffsetParams{
				AgentID:        f.agentID,
				SessionID:      session.ID,
				ExpectedOffset: 0,
				NewOffset:      4,
			},
			now,
		)
		if err != nil {
			t.Fatalf("AdvanceOffset: %v", err)
		}

		got, err := h.Repos.UploadSessions.GetForUpload(
			context.Background(),
			ingestion.GetUploadSessionParams{
				AgentID:   f.agentID,
				SessionID: session.ID,
			},
		)
		if err != nil {
			t.Fatalf("GetForUpload: %v", err)
		}

		if got.DurableOffset != 4 {
			t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset_RejectsStaleCAS", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)

		now := time.Now().UTC()

		first := ingestion.AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      4,
		}

		if err := h.Repos.UploadSessions.AdvanceOffset(ctx, first, now); err != nil {
			t.Fatalf("first AdvanceOffset: %v", err)
		}

		// The caller still believes the durable offset is zero.
		// The database must reject this stale CAS.
		err := h.Repos.UploadSessions.AdvanceOffset(ctx, first, now)

		if !errors.Is(err, ingestion.ErrUploadOffsetConflict) {
			t.Fatalf("error = %v, want ErrUploadOffsetConflict", err)
		}

		got, err := h.Repos.UploadSessions.GetForUpload(
			ctx,
			ingestion.GetUploadSessionParams{
				AgentID:   f.agentID,
				SessionID: session.ID,
			},
		)
		if err != nil {
			t.Fatalf("GetForUpload: %v", err)
		}

		if got.DurableOffset != 4 {
			t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset_ConcurrentCAS", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		const workers = 2

		var wg sync.WaitGroup
		wg.Add(workers)

		results := make(chan error, workers)

		for range workers {
			go func() {
				defer wg.Done()

				results <- h.Repos.UploadSessions.AdvanceOffset(
					context.Background(),
					ingestion.AdvanceUploadOffsetParams{
						AgentID:        f.agentID,
						SessionID:      session.ID,
						ExpectedOffset: 0,
						NewOffset:      4,
					},
					time.Now().UTC(),
				)
			}()
		}

		wg.Wait()
		close(results)

		var successes int
		var conflicts int

		for err := range results {
			switch {
			case err == nil:
				successes++

			case errors.Is(err, ingestion.ErrUploadOffsetConflict):
				conflicts++

			default:
				t.Fatalf("unexpected concurrent CAS error: %v", err)
			}
		}

		if successes != 1 {
			t.Fatalf("successful CAS operations = %d, want 1", successes)
		}

		if conflicts != 1 {
			t.Fatalf("CAS conflicts = %d, want 1", conflicts)
		}

		got, err := h.Repos.UploadSessions.GetForUpload(
			context.Background(),
			ingestion.GetUploadSessionParams{
				AgentID:   f.agentID,
				SessionID: session.ID,
			},
		)
		if err != nil {
			t.Fatalf("GetForUpload: %v", err)
		}

		if got.DurableOffset != 4 {
			t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset_RejectsInvalidOffset", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		tests := []struct {
			name     string
			expected int64
			next     int64
		}{
			{
				name:     "negative expected offset",
				expected: -1,
				next:     4,
			},
			{
				name:     "negative new offset",
				expected: 0,
				next:     -1,
			},
			{
				name:     "zero length advancement",
				expected: 0,
				next:     0,
			},
			{
				name:     "new offset exceeds expected size",
				expected: 0,
				next:     session.ExpectedSize + 1,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				err := h.Repos.UploadSessions.AdvanceOffset(
					context.Background(),
					ingestion.AdvanceUploadOffsetParams{
						AgentID:        f.agentID,
						SessionID:      session.ID,
						ExpectedOffset: tt.expected,
						NewOffset:      tt.next,
					},
					time.Now().UTC(),
				)

				if !errors.Is(err, ingestion.ErrInvalidUploadOffset) {
					t.Fatalf("error = %v, want ErrInvalidUploadOffset", err)
				}
			})
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset_RejectsExpiredSession", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)

		expiredAt := time.Now().UTC().Add(-time.Minute)

		err := h.UpdateUploadSessionExpiry(ctx, session.ID, expiredAt)
		if err != nil {
			t.Fatalf("expire test session: %v", err)
		}

		err = h.Repos.UploadSessions.AdvanceOffset(
			ctx,
			ingestion.AdvanceUploadOffsetParams{
				AgentID:        f.agentID,
				SessionID:      session.ID,
				ExpectedOffset: 0,
				NewOffset:      4,
			},
			time.Now().UTC(),
		)

		if !errors.Is(err, ingestion.ErrUploadSessionExpired) {
			t.Fatalf("error = %v, want ErrUploadSessionExpired", err)
		}

		uploadSess, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: session.ID,
		})

		if err != nil {
			t.Fatalf("load session state: %v", err)
		}

		if string(uploadSess.State) != string(ingestion.UploadStateExpired) {
			t.Fatalf("state = %q, want EXPIRED", uploadSess.State)
		}
	})

	t.Run("UploadSessionRepo_AdvanceOffset_RejectsNonUploadingSession", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)

		err := h.UpdateUploadSessionState(ctx, session.ID, "STAGED")

		if err != nil {
			t.Fatalf("stage test session: %v", err)
		}

		err = h.Repos.UploadSessions.AdvanceOffset(
			ctx,
			ingestion.AdvanceUploadOffsetParams{
				AgentID:        f.agentID,
				SessionID:      session.ID,
				ExpectedOffset: 0,
				NewOffset:      4,
			},
			time.Now().UTC(),
		)

		if !errors.Is(err, ingestion.ErrUploadSessionNotActive) {
			t.Fatalf("error = %v, want ErrUploadSessionNotActive", err)
		}
	})

	t.Run("UploadSessionRepo_GetByID", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)

		got, err := h.Repos.UploadSessions.GetByID(ctx, session.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.ID != session.ID ||
			got.AgentID != f.agentID ||
			got.SourceID != f.sourceID ||
			got.RelativePath != session.RelativePath ||
			got.ExpectedSize != session.ExpectedSize ||
			got.State != ingestion.UploadStateUploading {
			t.Fatalf("unexpected session from GetByID: %+v", got)
		}

		if _, err := h.Repos.UploadSessions.GetByID(ctx, uuid.NewString()); !errors.Is(err, ingestion.ErrUploadSessionNotFound) {
			t.Fatalf("GetByID unknown err = %v, want ErrUploadSessionNotFound", err)
		}
	})

	t.Run("UploadSessionRepo_List", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		f1 := newUploadTestFixture(t, ctx, h)
		f2 := newUploadTestFixture(t, ctx, h)

		createSessionAtPath := func(f *uploadTestFixture, relPath string) ingestion.UploadSession {
			req := uploadTestRequest(f.agentID, f.sourceID, 1, "content-"+relPath)
			req.RelativePath = relPath
			res, err := h.Repos.UploadSessions.InitUpload(ctx, req, time.Now().UTC(), time.Hour)
			if err != nil {
				t.Fatalf("InitUpload(%s): %v", relPath, err)
			}
			if res.Session == nil {
				t.Fatalf("InitUpload(%s): expected session", relPath)
			}
			return *res.Session
		}

		s1 := createSessionAtPath(f1, "a.txt")
		s2 := createSessionAtPath(f1, "b.txt")
		s3 := createSessionAtPath(f1, "c.txt")
		_ = createSessionAtPath(f2, "d.txt")

		if err := h.UpdateUploadSessionState(ctx, s2.ID, string(ingestion.UploadStateStaged)); err != nil {
			t.Fatalf("stage s2: %v", err)
		}

		if _, err := h.Repos.UploadSessions.List(ctx, ingestion.ListUploadsFilter{
			Cursor: "invalid-cursor",
		}); !errors.Is(err, repository.ErrInvalidCursor) {
			t.Fatalf("List invalid cursor err = %v, want ErrInvalidCursor", err)
		}

		page1, err := h.Repos.UploadSessions.List(ctx, ingestion.ListUploadsFilter{
			AgentID: f1.agentID,
			Limit:   2,
		})
		if err != nil {
			t.Fatalf("List page 1: %v", err)
		}
		if len(page1.Items) != 2 || page1.NextCursor == "" {
			t.Fatalf("unexpected page 1: %+v", page1)
		}

		page2, err := h.Repos.UploadSessions.List(ctx, ingestion.ListUploadsFilter{
			AgentID: f1.agentID,
			Limit:   2,
			Cursor:  page1.NextCursor,
		})
		if err != nil {
			t.Fatalf("List page 2: %v", err)
		}
		if len(page2.Items) != 1 || page2.NextCursor != "" {
			t.Fatalf("unexpected page 2: %+v", page2)
		}

		gotIDs := map[string]bool{
			page1.Items[0].ID: true,
			page1.Items[1].ID: true,
			page2.Items[0].ID: true,
		}
		if !gotIDs[s1.ID] || !gotIDs[s2.ID] || !gotIDs[s3.ID] || len(gotIDs) != 3 {
			t.Fatalf("unexpected listed sessions: got=%v want={%s,%s,%s}", gotIDs, s1.ID, s2.ID, s3.ID)
		}

		bySource, err := h.Repos.UploadSessions.List(ctx, ingestion.ListUploadsFilter{
			SourceID: f1.sourceID,
		})
		if err != nil {
			t.Fatalf("List by SourceID: %v", err)
		}
		if len(bySource.Items) != 3 {
			t.Fatalf("List by SourceID len = %d, want 3", len(bySource.Items))
		}

		staged := ingestion.UploadStateStaged
		byStatus, err := h.Repos.UploadSessions.List(ctx, ingestion.ListUploadsFilter{
			AgentID: f1.agentID,
			Status:  &staged,
		})
		if err != nil {
			t.Fatalf("List by Status: %v", err)
		}
		if len(byStatus.Items) != 1 || byStatus.Items[0].ID != s2.ID {
			t.Fatalf("List by Status items = %+v, want [%s]", byStatus.Items, s2.ID)
		}
	})
}
