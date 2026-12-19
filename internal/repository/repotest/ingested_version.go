package repotest

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

type ingestedVersionTestData struct {
	fixture *uploadTestFixture
	session ingestion.UploadSession
	params  ingestion.CommitVersionParams
}

func newIngestedVersionTestData(
	t *testing.T,
	h *SharedRepoForDBBackends,
	state ingestion.UploadState,
) *ingestedVersionTestData {
	t.Helper()

	if h.DeleteUploadSession == nil {
		t.Fatal("test harness does not provide DeleteUploadSession")
	}

	ctx := context.Background()
	fixture := newUploadTestFixture(t, ctx, h)
	session := createUploadTestSession(t, h.Repos, fixture)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := h.DeleteUploadSession(cleanupCtx, session.ID); err != nil {
			t.Errorf("delete upload session: %v", err)
		}
	})

	if err := h.sharedUpdateOffset(ctx, session.ID, int(session.ExpectedSize)); err != nil {
		t.Fatalf("set durable offset: %v", err)
	}
	if state != ingestion.UploadStateUploading {
		if err := h.UpdateUploadSessionState(ctx, session.ID, string(state)); err != nil {
			t.Fatalf("set upload session state: %v", err)
		}
	}

	return &ingestedVersionTestData{
		fixture: fixture,
		session: session,
		params: ingestion.CommitVersionParams{
			SessionID:             session.ID,
			AgentID:               session.AgentID,
			SourceID:              session.SourceID,
			RelativePath:          session.RelativePath,
			ObservationGeneration: session.ObservationGeneration,
			SizeBytes:             session.ExpectedSize,
			ContentSHA256:         session.ExpectedSHA256,
			ObjectKey:             "objects/" + session.ID,
			SourceMtimeNS:         session.SourceMTimeNs,
			SourceCtimeNS:         session.SourceCTimeNs,
			Now:                   time.Date(2026, 12, 4, 12, 0, 0, 123000000, time.UTC),
		},
	}
}

func runIngestedVersionSuite(
	t *testing.T,
	sharedRepo func(t *testing.T) *SharedRepoForDBBackends,
) {
	t.Run("ListStaged", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		uploads, err := h.Repos.UploadSessions.ListStaged(
			context.Background(),
			time.Now(),
			int(^uint(0)>>1),
		)
		if err != nil {
			t.Fatalf("ListStaged: %v", err)
		}

		for _, upload := range uploads {
			if upload.ID != data.session.ID {
				continue
			}
			if upload.AgentID != data.fixture.agentID {
				t.Fatalf("agent ID = %q, want %q", upload.AgentID, data.fixture.agentID)
			}
			if upload.SourceID != data.fixture.sourceID {
				t.Fatalf("source ID = %q, want %q", upload.SourceID, data.fixture.sourceID)
			}
			if upload.ExpectedSize != data.params.SizeBytes {
				t.Fatalf("expected size = %d, want %d", upload.ExpectedSize, data.params.SizeBytes)
			}
			return
		}
		t.Fatal("staged session was not returned")
	})

	t.Run("ListStagedRejectsInvalidLimit", func(t *testing.T) {
		h := sharedRepo(t)
		if _, err := h.Repos.UploadSessions.ListStaged(context.Background(), time.Now(), 0); err == nil {
			t.Fatal("expected invalid limit error")
		}
	})

	t.Run("Commit", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		if err := h.Repos.Versions.Commit(context.Background(), data.params); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		session, err := h.Repos.UploadSessions.GetForUpload(context.Background(), ingestion.GetUploadSessionParams{
			AgentID:   data.session.AgentID,
			SessionID: data.session.ID,
		})
		if err != nil {
			t.Fatalf("get committed session: %v", err)
		}
		if session.State != ingestion.UploadStateCommitted {
			t.Fatalf("session state = %s, want COMMITTED", session.State)
		}

		object, err := h.Repos.ContentObjects.GetBySHA256(context.Background(), data.params.ContentSHA256)
		if err != nil {
			t.Fatalf("get content object: %v", err)
		}
		if object.SizeBytes != data.params.SizeBytes || object.ObjectKey != data.params.ObjectKey {
			t.Fatalf("unexpected content object: %+v", object)
		}

		versions, err := h.Repos.Versions.ListByPath(
			context.Background(),
			data.params.SourceID,
			data.params.RelativePath,
			10,
		)
		if err != nil {
			t.Fatalf("ListByPath: %v", err)
		}
		if len(versions) != 1 {
			t.Fatalf("ingested versions = %d, want 1", len(versions))
		}
	})

	t.Run("CommitIsIdempotent", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		for i := 0; i < 3; i++ {
			if err := h.Repos.Versions.Commit(context.Background(), data.params); err != nil {
				t.Fatalf("commit attempt %d: %v", i+1, err)
			}
		}

		versions, err := h.Repos.Versions.ListByPath(
			context.Background(),
			data.params.SourceID,
			data.params.RelativePath,
			10,
		)
		if err != nil {
			t.Fatalf("ListByPath: %v", err)
		}
		if len(versions) != 1 {
			t.Fatalf("ingested versions = %d, want 1", len(versions))
		}
	})

	t.Run("CommitAndQuery", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		if err := h.Repos.Versions.Commit(context.Background(), data.params); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		version, err := h.Repos.Versions.GetLatest(
			context.Background(),
			data.session.SourceID,
			data.session.RelativePath,
		)
		if err != nil {
			t.Fatalf("GetLatest: %v", err)
		}
		if version.SourceID != data.session.SourceID ||
			version.RelativePath != data.session.RelativePath ||
			version.ObservationGeneration != data.session.ObservationGeneration ||
			version.SizeBytes != data.session.ExpectedSize ||
			!version.CommittedAt.Equal(data.params.Now.Truncate(time.Microsecond)) {
			t.Fatalf("unexpected latest version: %+v", version)
		}

		versions, err := h.Repos.Versions.ListByPath(
			context.Background(),
			data.session.SourceID,
			data.session.RelativePath,
			10,
		)
		if err != nil {
			t.Fatalf("ListByPath: %v", err)
		}
		if len(versions) != 1 || versions[0].ID != version.ID {
			t.Fatalf("versions = %+v, want one copy of latest version %+v", versions, version)
		}

		conflictingParams := data.params
		conflictingParams.ObjectKey = "objects/conflicting"
		if err := h.Repos.Versions.Commit(context.Background(), conflictingParams); !errors.Is(err, ingestion.ErrPromotionConflict) {
			t.Fatalf("expected conflicting retry to fail with ErrPromotionConflict, got %v", err)
		}

		if _, err := h.Repos.Versions.ListByPath(
			context.Background(),
			data.session.SourceID,
			data.session.RelativePath,
			0,
		); err == nil {
			t.Fatal("expected ListByPath to reject a non-positive limit")
		}
	})

	t.Run("CommitRejectsParameterMismatches", func(t *testing.T) {
		tests := []struct {
			name   string
			mutate func(*ingestion.CommitVersionParams)
		}{
			{
				name: "wrong agent",
				mutate: func(params *ingestion.CommitVersionParams) {
					params.AgentID = "wrong-agent"
				},
			},
			{
				name: "wrong source",
				mutate: func(params *ingestion.CommitVersionParams) {
					params.SourceID = "wrong-source"
				},
			},
			{
				name: "wrong generation",
				mutate: func(params *ingestion.CommitVersionParams) {
					params.ObservationGeneration++
				},
			},
			{
				name: "different hash",
				mutate: func(params *ingestion.CommitVersionParams) {
					params.ContentSHA256 = append([]byte(nil), params.ContentSHA256...)
					params.ContentSHA256[0] ^= 0xff
				},
			},
			{
				name: "different size",
				mutate: func(params *ingestion.CommitVersionParams) {
					params.SizeBytes++
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				h := sharedRepo(t)
				data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)
				params := data.params
				tt.mutate(&params)

				err := h.Repos.Versions.Commit(context.Background(), params)
				if !errors.Is(err, ingestion.ErrPromotionConflict) {
					t.Fatalf("expected ErrPromotionConflict, got %v", err)
				}
			})
		}
	})

	t.Run("CommitRejectsNonStagedSessions", func(t *testing.T) {
		states := []ingestion.UploadState{
			ingestion.UploadStateUploading,
			ingestion.UploadStateExpired,
			ingestion.UploadStateSuperseded,
			ingestion.UploadStateRejected,
		}
		for _, state := range states {
			t.Run(string(state), func(t *testing.T) {
				h := sharedRepo(t)
				data := newIngestedVersionTestData(t, h, state)

				err := h.Repos.Versions.Commit(context.Background(), data.params)
				if !errors.Is(err, ingestion.ErrSessionNotStaged) {
					t.Fatalf("expected ErrSessionNotStaged, got %v", err)
				}
			})
		}
	})

	t.Run("CommitConcurrentRetries", func(t *testing.T) {
		h := sharedRepo(t)
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		const workers = 10
		start := make(chan struct{})
		errs := make(chan error, workers)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- h.Repos.Versions.Commit(context.Background(), data.params)
			}()
		}

		close(start)
		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Errorf("concurrent commit failed: %v", err)
			}
		}

		session, err := h.Repos.UploadSessions.GetForUpload(context.Background(), ingestion.GetUploadSessionParams{
			AgentID:   data.session.AgentID,
			SessionID: data.session.ID,
		})
		if err != nil {
			t.Fatalf("get committed session: %v", err)
		}
		if session.State != ingestion.UploadStateCommitted {
			t.Fatalf("session state = %s, want COMMITTED", session.State)
		}

		versions, err := h.Repos.Versions.ListByPath(
			context.Background(),
			data.params.SourceID,
			data.params.RelativePath,
			10,
		)
		if err != nil {
			t.Fatalf("ListByPath: %v", err)
		}
		if len(versions) != 1 {
			t.Fatalf("ingested versions = %d, want 1", len(versions))
		}
	})

	t.Run("GetByID", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()
		data := newIngestedVersionTestData(t, h, ingestion.UploadStateStaged)

		if err := h.Repos.Versions.Commit(ctx, data.params); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		latest, err := h.Repos.Versions.GetLatest(ctx, data.params.SourceID, data.params.RelativePath)
		if err != nil {
			t.Fatalf("GetLatest: %v", err)
		}

		got, err := h.Repos.Versions.GetByID(ctx, latest.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.ID != latest.ID ||
			got.SessionID == nil || *got.SessionID != data.session.ID ||
			got.SourceID != data.params.SourceID ||
			got.AgentID != data.params.AgentID ||
			got.RelativePath != data.params.RelativePath ||
			got.ObservationGeneration != data.params.ObservationGeneration ||
			!bytes.Equal(got.ContentSHA256, data.params.ContentSHA256) ||
			got.SizeBytes != data.params.SizeBytes ||
			!got.CommittedAt.Equal(data.params.Now.Truncate(time.Microsecond)) {
			t.Fatalf("unexpected version from GetByID: %+v", got)
		}

		if _, err := h.Repos.Versions.GetByID(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("GetByID unknown err = %v, want ErrNotFound", err)
		}
	})

	t.Run("List", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		f1 := newUploadTestFixture(t, ctx, h)
		f2 := newUploadTestFixture(t, ctx, h)

		secondSourceID := uuid.NewString()
		if err := h.Repos.Sources.Create(ctx, agent.CreateSourceParams{
			ID:              secondSourceID,
			AgentID:         f1.agentID,
			Name:            "second-source",
			RootPathLabel:   "/data2",
			ScanIntervalSec: 300,
			MaxFileBytes:    10737418240,
		}); err != nil {
			t.Fatalf("create second source: %v", err)
		}

		commitAt := func(agentID, sourceID, relPath string, at time.Time) ingestion.IngestedVersion {
			req := uploadTestRequest(agentID, sourceID, 1, "version-"+relPath+"-"+uuid.NewString())
			req.RelativePath = relPath
			initRes, err := h.Repos.UploadSessions.InitUpload(ctx, req, time.Now().UTC(), time.Hour)
			if err != nil {
				t.Fatalf("InitUpload: %v", err)
			}
			sess := initRes.Session
			if err := h.sharedUpdateOffset(ctx, sess.ID, int(sess.ExpectedSize)); err != nil {
				t.Fatalf("set offset: %v", err)
			}
			if err := h.UpdateUploadSessionState(ctx, sess.ID, string(ingestion.UploadStateStaged)); err != nil {
				t.Fatalf("stage session: %v", err)
			}
			if err := h.Repos.Versions.Commit(ctx, ingestion.CommitVersionParams{
				SessionID:             sess.ID,
				AgentID:               agentID,
				SourceID:              sourceID,
				RelativePath:          relPath,
				ObservationGeneration: sess.ObservationGeneration,
				SizeBytes:             sess.ExpectedSize,
				ContentSHA256:         sess.ExpectedSHA256,
				ObjectKey:             "objects/" + sess.ID,
				SourceMtimeNS:         sess.SourceMTimeNs,
				SourceCtimeNS:         sess.SourceCTimeNs,
				Now:                   at,
			}); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			v, err := h.Repos.Versions.GetLatest(ctx, sourceID, relPath)
			if err != nil {
				t.Fatalf("GetLatest: %v", err)
			}
			return v
		}

		t1 := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
		t2 := t1.Add(time.Minute)
		t3 := t1.Add(2 * time.Minute)

		v1 := commitAt(f1.agentID, f1.sourceID, "docs/a.txt", t1)
		v2 := commitAt(f1.agentID, f1.sourceID, "docs/b.txt", t2)
		v3 := commitAt(f1.agentID, secondSourceID, "docs/a.txt", t3)
		_ = commitAt(f2.agentID, f2.sourceID, "docs/a.txt", t3)

		if _, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			Cursor: "invalid-cursor",
		}); !errors.Is(err, repository.ErrInvalidCursor) {
			t.Fatalf("List invalid cursor err = %v, want ErrInvalidCursor", err)
		}

		page1, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			AgentID: f1.agentID,
			Limit:   2,
		})
		if err != nil {
			t.Fatalf("List page 1: %v", err)
		}
		if len(page1.Items) != 2 || page1.Items[0].ID != v3.ID || page1.Items[1].ID != v2.ID || page1.NextCursor == "" {
			t.Fatalf("unexpected page 1: %+v", page1)
		}

		page2, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			AgentID: f1.agentID,
			Limit:   2,
			Cursor:  page1.NextCursor,
		})
		if err != nil {
			t.Fatalf("List page 2: %v", err)
		}
		if len(page2.Items) != 1 || page2.Items[0].ID != v1.ID || page2.NextCursor != "" {
			t.Fatalf("unexpected page 2: %+v", page2)
		}

		bySource, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			SourceID: f1.sourceID,
		})
		if err != nil {
			t.Fatalf("List by SourceID: %v", err)
		}
		if len(bySource.Items) != 2 || bySource.Items[0].ID != v2.ID || bySource.Items[1].ID != v1.ID {
			t.Fatalf("unexpected List by SourceID: %+v", bySource.Items)
		}

		byPath, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			AgentID: f1.agentID,
			Path:    "docs/a.txt",
		})
		if err != nil {
			t.Fatalf("List by Path: %v", err)
		}
		if len(byPath.Items) != 2 || byPath.Items[0].ID != v3.ID || byPath.Items[1].ID != v1.ID {
			t.Fatalf("unexpected List by Path: %+v", byPath.Items)
		}

		byRange, err := h.Repos.Versions.List(ctx, ingestion.ListVersionsFilter{
			AgentID: f1.agentID,
			After:   &t2,
			Before:  &t2,
		})
		if err != nil {
			t.Fatalf("List by After/Before: %v", err)
		}
		if len(byRange.Items) != 1 || byRange.Items[0].ID != v2.ID {
			t.Fatalf("unexpected List by After/Before: %+v", byRange.Items)
		}
	})
}
