package uploadcommit

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

type schedulerFixture struct {
	db          testutil.TestDB
	staging     *testutil.Staging
	objectStore *testutil.ObjectStore
	decorated   *testutil.DecoratedRepositories
	objects     *testutil.ObjectStoreDecorator
	service     *UploadCommitService
	agentID     string
	sourceID    string

	mu               sync.Mutex
	listOverride     func(context.Context, time.Time, int) ([]UploadSession, error)
	listCalls        int
	listResultCounts []int
	listCalled       chan struct{}
	verifyEntered    chan struct{}
	releaseVerify    chan struct{}
}

func newSchedulerFixture(
	t *testing.T,
	batchSize int,
	scanInterval time.Duration,
) *schedulerFixture {
	t.Helper()

	objectStore := testutil.NewObjectStore(t)
	db := testutil.NewTestDB(t)
	staging := testutil.NewStaging(t)
	agent := db.SeedAgent(t, "upload-scheduler-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	decorated := db.Decorated()
	fixture := &schedulerFixture{
		db:          db,
		staging:     staging,
		objectStore: objectStore,
		decorated:   decorated,
		objects:     objectStore.Decorator(),
		agentID:     agent.ID,
		sourceID:    source.ID,
		listCalled:  make(chan struct{}, 64),
	}

	decorated.UploadSessions.ListStagedFn = func(
		ctx context.Context,
		now time.Time,
		limit int,
	) ([]UploadSession, error) {
		fixture.mu.Lock()
		fixture.listCalls++
		override := fixture.listOverride
		fixture.mu.Unlock()
		select {
		case fixture.listCalled <- struct{}{}:
		default:
		}

		if override != nil {
			uploads, err := override(ctx, now, limit)
			if err == nil {
				fixture.mu.Lock()
				fixture.listResultCounts = append(fixture.listResultCounts, len(uploads))
				fixture.mu.Unlock()
			}
			return uploads, err
		}
		uploads, err := db.Repositories().UploadSessions.ListStaged(ctx, now, limit)
		if err == nil {
			fixture.mu.Lock()
			fixture.listResultCounts = append(fixture.listResultCounts, len(uploads))
			fixture.mu.Unlock()
		}
		return uploads, err
	}
	fixture.objects.VerifyFn = func(
		ctx context.Context,
		key string,
		hash []byte,
		size int64,
	) (bool, error) {
		fixture.mu.Lock()
		entered, release := fixture.verifyEntered, fixture.releaseVerify
		fixture.mu.Unlock()
		if release != nil {
			if entered != nil {
				select {
				case entered <- struct{}{}:
				default:
				}
			}
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-release:
			}
		}
		return objectStore.Store.Verify(ctx, key, hash, size)
	}

	service, err := NewUploadCommitService(
		context.Background(),
		decorated.Repositories().Versions,
		decorated.Repositories().UploadSessions,
		staging.FS,
		fixture.objects,
		1,
		batchSize,
		SchedulerConfig{
			BatchSize:     batchSize,
			ScanInterval:  scanInterval,
			RetryInterval: time.Millisecond,
		},
	)
	if err != nil {
		t.Fatalf("create upload commit service: %v", err)
	}
	fixture.service = service
	t.Cleanup(service.Close)

	return fixture
}

func (f *schedulerFixture) setListOverride(
	fn func(context.Context, time.Time, int) ([]UploadSession, error),
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listOverride = fn
}

func (f *schedulerFixture) listStats() (int, []int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls, append([]int(nil), f.listResultCounts...)
}

func (f *schedulerFixture) newStagedUpload(t *testing.T, name string) UploadSession {
	t.Helper()

	ctx := context.Background()
	now := time.Now().UTC()
	content := []byte(name + ":" + uuid.NewString())
	hash := sha256.Sum256(content)
	created, err := f.db.Repositories().UploadSessions.InitUpload(
		ctx,
		InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              f.sourceID,
			RelativePath:          "scheduler/" + name + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize upload %q: %v", name, err)
	}
	if created.Disposition != InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize upload %q returned %+v, want a new session", name, created)
	}

	file, err := f.staging.FS.Create(created.Session.ID)
	if err != nil {
		t.Fatalf("create staging file for %q: %v", name, err)
	}
	written, writeErr := file.WriteAt(content, 0)
	if writeErr == nil && written != len(content) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		t.Fatalf("write staging file for %q: %v", name, err)
	}

	if err := f.db.Repositories().UploadSessions.AdvanceOffset(
		ctx,
		AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      created.Session.ID,
			NewOffset:      int64(len(content)),
			ExpectedOffset: 0,
		},
		now,
	); err != nil {
		t.Fatalf("advance offset for %q: %v", name, err)
	}
	if err := f.db.Repositories().UploadSessions.MarkStaged(
		ctx,
		MarkUploadStagedParams{
			AgentID:        f.agentID,
			SessionID:      created.Session.ID,
			ExpectedSHA256: hash[:],
		},
		now,
	); err != nil {
		t.Fatalf("mark upload %q staged: %v", name, err)
	}

	session, err := f.db.Repositories().UploadSessions.GetForUpload(ctx, GetUploadSessionParams{
		AgentID:   f.agentID,
		SessionID: created.Session.ID,
	})
	if err != nil {
		t.Fatalf("load staged upload %q: %v", name, err)
	}
	return session
}

func (f *schedulerFixture) blockVerification() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.verifyEntered = make(chan struct{}, 1)
	f.releaseVerify = make(chan struct{})
}

func TestScanListsOnlyOneBatch(t *testing.T) {
	fixture := newSchedulerFixture(t, 2, time.Hour)
	fixture.blockVerification()
	staged := []UploadSession{
		fixture.newStagedUpload(t, "first"),
		fixture.newStagedUpload(t, "second"),
		fixture.newStagedUpload(t, "third"),
	}
	fixture.setListOverride(func(_ context.Context, _ time.Time, limit int) ([]UploadSession, error) {
		if limit < 0 {
			limit = 0
		}
		if limit < len(staged) {
			return staged[:limit], nil
		}
		return staged, nil
	})

	if err := fixture.service.scan(context.Background()); err != nil {
		t.Fatalf("scan staged uploads: %v", err)
	}
	select {
	case <-fixture.verifyEntered:
	case <-time.After(time.Second):
		t.Fatal("worker did not begin promoting a staged upload")
	}

	calls, counts := fixture.listStats()
	if calls != 1 {
		t.Fatalf("staged-upload queries = %d, want 1", calls)
	}
	if len(counts) != 1 || counts[0] != 2 {
		t.Fatalf("staged uploads returned = %v, want one batch of 2", counts)
	}
}

func TestScanReturnsListError(t *testing.T) {
	fixture := newSchedulerFixture(t, 2, time.Hour)
	wantErr := errors.New("repository unavailable")
	fixture.setListOverride(func(context.Context, time.Time, int) ([]UploadSession, error) {
		return nil, wantErr
	})

	if err := fixture.service.scan(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("expected wrapped repository error, got %v", err)
	}
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	fixture := newSchedulerFixture(t, 2, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- fixture.service.Run(ctx)
	}()

	select {
	case <-fixture.listCalled:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not perform its initial scan")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("scheduler returned error after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduler did not stop after cancellation")
	}
}

func TestRunSurvivesTransientListStagedErrors(t *testing.T) {
	fixture := newSchedulerFixture(t, 10, 5*time.Millisecond)
	fixture.setListOverride(func(context.Context, time.Time, int) ([]UploadSession, error) {
		return nil, errors.New("db down")
	})
	fixture.service.scanBackoffInitial = time.Millisecond
	fixture.service.scanBackoffMax = 4 * time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- fixture.service.Run(ctx) }()

	for i := 0; i < 5; i++ {
		select {
		case <-fixture.listCalled:
		case <-time.After(2 * time.Second):
			t.Fatalf("scan %d was not retried after an error", i)
		}
	}

	select {
	case err := <-done:
		t.Fatalf("Run returned after a transient error: %v", err)
	default:
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v on cancellation, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
}

func TestRunSurvivesScanPanic(t *testing.T) {
	fixture := newSchedulerFixture(t, 10, 5*time.Millisecond)
	fixture.setListOverride(func(context.Context, time.Time, int) ([]UploadSession, error) {
		panic("boom")
	})
	fixture.service.scanBackoffInitial = time.Millisecond
	fixture.service.scanBackoffMax = 2 * time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fixture.service.Run(ctx) }()

	for i := 0; i < 3; i++ {
		select {
		case <-fixture.listCalled:
		case <-time.After(2 * time.Second):
			t.Fatal("scan was not retried after a panic")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not stop after cancellation")
	}
}
