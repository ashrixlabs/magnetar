package repotest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/google/uuid"
)

func runUploadFinalizationSuite(t *testing.T, sharedDBRepo func(t *testing.T) *SharedRepoForDBBackends) {
	t.Helper()
	t.Run("RejectInvalidParams", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		params := ingestion.MarkUploadStagedParams{
			AgentID:   "agent",
			SessionID: "session",
		}
		for _, transition := range []struct {
			name string
			run  func() error
		}{
			{
				name: "MarkStaged",
				run: func() error {
					return h.Repos.UploadSessions.MarkStaged(ctx, params, time.Now().UTC())
				},
			},
			{
				name: "MarkRejected",
				run: func() error {
					return h.Repos.UploadSessions.MarkRejected(ctx, params, time.Now().UTC())
				},
			},
		} {
			t.Run(transition.name, func(t *testing.T) {
				if err := transition.run(); !errors.Is(err, ingestion.ErrInvalidUploadRequest) {
					t.Fatalf("error = %v, want ErrInvalidUploadRequest", err)
				}
			})
		}
	})

	t.Run("MarkStaged", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		if err := h.sharedUpdateOffset(ctx, session.ID, int(session.ExpectedSize)); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		params := ingestion.MarkUploadStagedParams{AgentID: f.agentID, SessionID: session.ID, ExpectedSHA256: session.ExpectedSHA256}
		if err := h.Repos.UploadSessions.MarkStaged(ctx, params, now); err != nil {
			t.Fatalf("MarkStaged: %v", err)
		}
		got, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{AgentID: f.agentID, SessionID: session.ID})
		if err != nil {
			t.Fatal(err)
		}
		if got.State != ingestion.UploadStateStaged {
			t.Fatalf("state=%s, want STAGED", got.State)
		}
		if err := h.Repos.UploadSessions.MarkStaged(ctx, params, now.Add(time.Second)); err != nil {
			t.Fatalf("idempotent MarkStaged: %v", err)
		}
	})

	t.Run("MarkRejected", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		if err := h.sharedUpdateOffset(ctx, session.ID, int(session.ExpectedSize)); err != nil {
			t.Fatal(err)
		}
		params := ingestion.MarkUploadStagedParams{AgentID: f.agentID, SessionID: session.ID, ExpectedSHA256: session.ExpectedSHA256}
		if err := h.Repos.UploadSessions.MarkRejected(ctx, params, time.Now().UTC()); err != nil {
			t.Fatalf("MarkRejected: %v", err)
		}
		got, err := h.Repos.UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{AgentID: f.agentID, SessionID: session.ID})
		if err != nil {
			t.Fatal(err)
		}
		if got.State != ingestion.UploadStateRejected {
			t.Fatalf("state=%s, want REJECTED", got.State)
		}
	})

	t.Run("RejectIncomplete", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		err := h.Repos.UploadSessions.MarkStaged(ctx, ingestion.MarkUploadStagedParams{AgentID: f.agentID, SessionID: session.ID, ExpectedSHA256: session.ExpectedSHA256}, time.Now())
		if !errors.Is(err, ingestion.ErrUploadIncomplete) {
			t.Fatalf("error=%v, want ErrUploadIncomplete", err)
		}
	})

	t.Run("RejectExpired", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		if err := h.sharedUpdateOffset(ctx, session.ID, int(session.ExpectedSize)); err != nil {
			t.Fatal(err)
		}
		if h.UpdateUploadSessionExpiry == nil {
			t.Fatal("test harness does not provide UpdateUploadSessionExpiry")
		}
		if err := h.UpdateUploadSessionExpiry(ctx, session.ID, time.Now().Add(-time.Minute)); err != nil {
			t.Fatal(err)
		}
		params := ingestion.MarkUploadStagedParams{AgentID: f.agentID, SessionID: session.ID, ExpectedSHA256: session.ExpectedSHA256}
		err := h.Repos.UploadSessions.MarkStaged(ctx, params, time.Now().UTC())
		if !errors.Is(err, ingestion.ErrUploadSessionExpired) {
			t.Fatalf("error=%v, want ErrUploadSessionExpired", err)
		}
	})

	t.Run("RejectWrongAgent", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		err := h.Repos.UploadSessions.MarkStaged(ctx, ingestion.MarkUploadStagedParams{AgentID: uuid.NewString(), SessionID: session.ID, ExpectedSHA256: session.ExpectedSHA256}, time.Now())
		if !errors.Is(err, ingestion.ErrUploadSessionNotFound) {
			t.Fatalf("error=%v, want ErrUploadSessionNotFound", err)
		}
	})

	t.Run("RejectDigestMismatch", func(t *testing.T) {
		h := sharedDBRepo(t)
		ctx := context.Background()
		f := newUploadTestFixture(t, ctx, h)
		session := createUploadTestSession(t, h.Repos, f)
		wrong := append([]byte(nil), session.ExpectedSHA256...)
		wrong[0] ^= 0xff
		err := h.Repos.UploadSessions.MarkStaged(ctx, ingestion.MarkUploadStagedParams{AgentID: f.agentID, SessionID: session.ID, ExpectedSHA256: wrong}, time.Now())
		if !errors.Is(err, ingestion.ErrUploadObservationConflict) {
			t.Fatalf("error=%v, want digest conflict", err)
		}
	})
}

func (h *SharedRepoForDBBackends) sharedUpdateOffset(ctx context.Context, id string, offset int) error {
	if h.UpdateUploadSession == nil {
		return errors.New("test harness does not provide UpdateUploadSession")
	}
	return h.UpdateUploadSession(ctx, id, offset)
}
