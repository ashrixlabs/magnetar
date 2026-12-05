package upload_commit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

type schedulerTestUploadRepo struct {
	mu      sync.Mutex
	uploads []ingestion.UploadSession
	err     error
	calls   int
	called  chan struct{}
}

func (r *schedulerTestUploadRepo) ListStaged(
	_ context.Context,
	_ int,
) ([]ingestion.UploadSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.called != nil {
		select {
		case r.called <- struct{}{}:
		default:
		}
	}
	return append([]ingestion.UploadSession(nil), r.uploads...), r.err
}

func (r *schedulerTestUploadRepo) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func newSchedulerTestService(
	t *testing.T,
	uploadRepo stagedUploadRepository,
	batchSize int,
	scanInterval time.Duration,
) *UploadCommitService {
	t.Helper()

	service, err := NewUploadCommitService(
		context.Background(),
		&fakeCommitRepo{},
		uploadRepo,
		&fakeStagingStorage{dir: t.TempDir()},
		newFakeObjectStore(),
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
	t.Cleanup(service.Close)
	return service
}

func TestScanListsOnlyOneBatch(t *testing.T) {
	repo := &schedulerTestUploadRepo{
		uploads: []ingestion.UploadSession{
			{ID: "session-1"},
			{ID: "session-2"},
		},
	}
	service := newSchedulerTestService(t, repo, 2, time.Hour)

	if err := service.scan(context.Background()); err != nil {
		t.Fatalf("scan staged uploads: %v", err)
	}

	if got := repo.callCount(); got != 1 {
		t.Fatalf("expected one staged-upload query for a full batch, got %d", got)
	}
}

func TestScanReturnsListError(t *testing.T) {
	wantErr := errors.New("repository unavailable")
	repo := &schedulerTestUploadRepo{err: wantErr}
	service := newSchedulerTestService(t, repo, 2, time.Hour)

	if err := service.scan(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("expected wrapped repository error, got %v", err)
	}
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	repo := &schedulerTestUploadRepo{
		called: make(chan struct{}, 1),
	}
	service := newSchedulerTestService(t, repo, 2, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- service.Run(ctx)
	}()

	select {
	case <-repo.called:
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
