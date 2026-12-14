package repotest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/google/uuid"
)

type uploadRecoveryFixture struct {
	shared   *SharedRepoForDBBackends
	agentID  string
	sourceID string
}

func newUploadRecoveryFixture(t *testing.T, shared *SharedRepoForDBBackends) *uploadRecoveryFixture {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fixture := newUploadTestFixture(t, ctx, shared)
	return &uploadRecoveryFixture{
		shared:   shared,
		agentID:  fixture.agentID,
		sourceID: fixture.sourceID,
	}
}

func (f *uploadRecoveryFixture) createSession(
	t *testing.T,
	state string,
	offset int64,
) ingestion.UploadSession {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	content := fmt.Sprintf("%-256s", uuid.NewString())
	req := uploadTestRequest(f.agentID, f.sourceID, 1, content)
	req.RelativePath = fmt.Sprintf("recovery/%s.txt", state)

	result, err := f.shared.Repos.UploadSessions.InitUpload(
		ctx,
		req,
		time.Now().UTC(),
		time.Hour,
	)
	if err != nil {
		t.Fatalf("create upload session: %v", err)
	}
	if result.Session == nil {
		t.Fatal("expected upload session")
	}

	session := *result.Session
	if state != string(ingestion.UploadStateUploading) {
		if err := f.shared.UpdateUploadSessionState(ctx, session.ID, state); err != nil {
			t.Fatalf("configure upload state: %v", err)
		}
	}
	if offset != 0 {
		if err := f.shared.UpdateUploadSession(ctx, session.ID, int(offset)); err != nil {
			t.Fatalf("configure durable offset: %v", err)
		}
	}

	return session
}

func (f *uploadRecoveryFixture) durableOffset(
	t *testing.T,
	sessionID string,
) int64 {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	session, err := f.shared.Repos.UploadSessions.GetForUpload(
		ctx,
		ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: sessionID,
		},
	)
	if err != nil {
		t.Fatalf("read upload session: %v", err)
	}

	return session.DurableOffset
}

func runUploadSessionRecoverySuite(
	t *testing.T,
	sharedRepo func(t *testing.T) *SharedRepoForDBBackends,
) {
	t.Run("UploadRepo_ListForRecovery_AllStates", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))

		states := []string{
			string(ingestion.UploadStateUploading),
			string(ingestion.UploadStateStaged),
			string(ingestion.UploadStateCommitted),
			string(ingestion.UploadStateExpired),
			string(ingestion.UploadStateSuperseded),
			string(ingestion.UploadStateRejected),
		}

		expected := make(map[string]ingestion.UploadState, 2)
		for _, state := range states {
			session := f.createSession(t, state, 0)
			uploadState := ingestion.UploadState(state)
			if uploadState == ingestion.UploadStateUploading || uploadState == ingestion.UploadStateStaged {
				expected[session.ID] = uploadState
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		sessions, err := f.shared.Repos.UploadSessions.ListActiveUploadForRecovery(ctx)
		if err != nil {
			t.Fatalf("ListActiveUploadForRecovery: %v", err)
		}

		found := make(map[string]ingestion.UploadState, len(expected))
		for _, session := range sessions {
			if session.AgentID != f.agentID {
				continue
			}
			wantState, ok := expected[session.ID]
			if !ok {
				t.Fatalf("recovery query returned unexpected agent session %s", session.ID)
			}
			if session.State != wantState {
				t.Errorf("session %s state=%s, want %s", session.ID, session.State, wantState)
			}
			found[session.ID] = session.State
		}
		if len(found) != len(expected) {
			t.Fatalf("agent recovery sessions=%d, want %d", len(found), len(expected))
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))
		session := f.createSession(t, string(ingestion.UploadStateUploading), 128)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
			ctx,
			session.ID,
			128,
			time.Now().UTC(),
		); err != nil {
			t.Fatalf("ResetOffsetForRecovery: %v", err)
		}

		if got := f.durableOffset(t, session.ID); got != 0 {
			t.Fatalf("durable offset = %d, want 0", got)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_AlreadyZero", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))
		session := f.createSession(t, string(ingestion.UploadStateUploading), 0)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
			ctx,
			session.ID,
			0,
			time.Now().UTC(),
		); err != nil {
			t.Fatalf("expected idempotent success, got %v", err)
		}

		if got := f.durableOffset(t, session.ID); got != 0 {
			t.Fatalf("durable offset = %d, want 0", got)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_StaleOffset", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))
		session := f.createSession(t, string(ingestion.UploadStateUploading), 128)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
			ctx,
			session.ID,
			64,
			time.Now().UTC(),
		)
		if !errors.Is(err, ingestion.ErrUploadOffsetConflict) {
			t.Fatalf("expected ErrUploadOffsetConflict, got %v", err)
		}

		if got := f.durableOffset(t, session.ID); got != 128 {
			t.Fatalf("durable offset = %d, want 128", got)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_NotFound", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
			ctx,
			uuid.NewString(),
			0,
			time.Now().UTC(),
		)
		if !errors.Is(err, ingestion.ErrUploadSessionNotFound) {
			t.Fatalf("expected ErrUploadSessionNotFound, got %v", err)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_NegativeOffset", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))
		session := f.createSession(t, string(ingestion.UploadStateUploading), 0)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
			ctx,
			session.ID,
			-1,
			time.Now().UTC(),
		)
		if !errors.Is(err, ingestion.ErrInvalidUploadOffset) {
			t.Fatalf("expected ErrInvalidUploadOffset, got %v", err)
		}

		if got := f.durableOffset(t, session.ID); got != 0 {
			t.Fatalf("durable offset = %d, want 0", got)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_Concurrent", func(t *testing.T) {
		f := newUploadRecoveryFixture(t, sharedRepo(t))
		session := f.createSession(t, string(ingestion.UploadStateUploading), 128)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		const workers = 2
		start := make(chan struct{})
		errs := make(chan error, workers)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
					ctx,
					session.ID,
					128,
					time.Now().UTC(),
				)
			}()
		}

		close(start)
		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Errorf("concurrent reset failed: %v", err)
			}
		}

		if got := f.durableOffset(t, session.ID); got != 0 {
			t.Fatalf("durable offset = %d, want 0", got)
		}
	})

	t.Run("UploadRepo_ResetOffsetForRecovery_RejectsNonUploading", func(t *testing.T) {
		states := []string{
			string(ingestion.UploadStateStaged),
			string(ingestion.UploadStateCommitted),
			string(ingestion.UploadStateExpired),
			string(ingestion.UploadStateSuperseded),
			string(ingestion.UploadStateRejected),
		}

		for _, state := range states {
			t.Run(state, func(t *testing.T) {
				f := newUploadRecoveryFixture(t, sharedRepo(t))
				session := f.createSession(t, state, 128)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				err := f.shared.Repos.UploadSessions.ResetOffsetForRecovery(
					ctx,
					session.ID,
					128,
					time.Now().UTC(),
				)
				if !errors.Is(err, ingestion.ErrUploadSessionNotActive) {
					t.Fatalf("expected ErrUploadSessionNotActive, got %v", err)
				}

				if got := f.durableOffset(t, session.ID); got != 128 {
					t.Fatalf("durable offset = %d, want 128", got)
				}
			})
		}
	})
}
