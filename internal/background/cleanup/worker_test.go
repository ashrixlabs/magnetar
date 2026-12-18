package cleanup_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/ashrixlabs/magnetar/internal/testutil"
)

type cleanupFixture struct {
	db        *testutil.SQLite
	staging   *testutil.Staging
	decorated *testutil.DecoratedRepositories
	agentID   string
	sourceID  string
}

func newCleanupFixture(t *testing.T) *cleanupFixture {
	t.Helper()

	db := testutil.NewSQLite(t)
	agent := db.SeedAgent(t, "cleanup-worker-test-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)

	return &cleanupFixture{
		db:        db,
		staging:   testutil.NewStaging(t),
		decorated: db.Decorated(),
		agentID:   agent.ID,
		sourceID:  source.ID,
	}
}

func (f *cleanupFixture) uploading(
	t *testing.T,
	name, relativePath string,
	generation int64,
	content []byte,
	createdAt time.Time,
	ttl time.Duration,
) ingestion.UploadSession {
	t.Helper()

	hash := sha256.Sum256(content)
	result, err := f.db.Repos.UploadSessions.InitUpload(
		context.Background(),
		ingestion.InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              f.sourceID,
			RelativePath:          relativePath,
			ObservationGeneration: generation,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
		},
		createdAt,
		ttl,
	)
	if err != nil {
		t.Fatalf("initialize %s upload: %v", name, err)
	}
	if result.Disposition != ingestion.InitUploadNewSession || result.Session == nil {
		t.Fatalf("initialize %s upload returned %+v, want a new session", name, result)
	}
	return *result.Session
}

func (f *cleanupFixture) stage(
	t *testing.T,
	name, relativePath string,
	content []byte,
	createdAt time.Time,
	ttl time.Duration,
	stagedAt time.Time,
) ingestion.UploadSession {
	t.Helper()

	session := f.uploading(t, name, relativePath, 1, content, createdAt, ttl)
	f.completeUpload(t, session, stagedAt)

	hash := sha256.Sum256(content)
	if err := f.db.Repos.UploadSessions.MarkStaged(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: hash[:],
		},
		stagedAt,
	); err != nil {
		t.Fatalf("stage %s upload: %v", name, err)
	}
	return session
}

func (f *cleanupFixture) completeUpload(
	t *testing.T,
	session ingestion.UploadSession,
	at time.Time,
) {
	t.Helper()

	if err := f.db.Repos.UploadSessions.AdvanceOffset(
		context.Background(),
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      session.ExpectedSize,
		},
		at,
	); err != nil {
		t.Fatalf("complete %s upload: %v", session.RelativePath, err)
	}
}

func (f *cleanupFixture) commit(
	t *testing.T,
	session ingestion.UploadSession,
	content []byte,
	committedAt time.Time,
) {
	t.Helper()

	key, err := s3.ObjectKey(session.ExpectedSHA256)
	if err != nil {
		t.Fatalf("create content object key: %v", err)
	}
	if err := f.db.Repos.Versions.Commit(
		context.Background(),
		ingestion.CommitVersionParams{
			SessionID:             session.ID,
			AgentID:               session.AgentID,
			SourceID:              session.SourceID,
			RelativePath:          session.RelativePath,
			ObservationGeneration: session.ObservationGeneration,
			SizeBytes:             int64(len(content)),
			ContentSHA256:         session.ExpectedSHA256,
			ObjectKey:             key,
			Now:                   committedAt,
		},
	); err != nil {
		t.Fatalf("commit %s upload: %v", session.RelativePath, err)
	}
}

func (f *cleanupFixture) reject(
	t *testing.T,
	name, relativePath string,
	content []byte,
	createdAt time.Time,
	ttl time.Duration,
	rejectedAt time.Time,
) ingestion.UploadSession {
	t.Helper()

	session := f.uploading(t, name, relativePath, 1, content, createdAt, ttl)
	f.completeUpload(t, session, rejectedAt)
	if err := f.db.Repos.UploadSessions.MarkRejected(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: session.ExpectedSHA256,
		},
		rejectedAt,
	); err != nil {
		t.Fatalf("reject %s upload: %v", name, err)
	}
	return session
}

func (f *cleanupFixture) seedStagingFile(t *testing.T, sessionID string) {
	t.Helper()

	file, err := f.staging.FS.Create(sessionID)
	if err != nil {
		t.Fatalf("create staging file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close staging file: %v", err)
	}
}

func (f *cleanupFixture) state(t *testing.T, session ingestion.UploadSession) ingestion.UploadState {
	t.Helper()

	current, err := f.db.Repos.UploadSessions.GetForUpload(context.Background(), ingestion.GetUploadSessionParams{
		AgentID:   session.AgentID,
		SessionID: session.ID,
	})
	if err != nil {
		t.Fatalf("get %s upload state: %v", session.RelativePath, err)
	}
	return current.State
}

func (f *cleanupFixture) assertStagingExists(t *testing.T, sessionID string, want bool) {
	t.Helper()

	file, err := f.staging.FS.Open(sessionID)
	if !want {
		if !errors.Is(err, staging.ErrStagingFileMissing) {
			t.Fatalf("open removed staging file error = %v, want missing", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("open staging file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close staging file: %v", err)
	}
}

func cleanupWorker(
	t *testing.T,
	repo cleanup.Repository,
	storage staging.Storage,
	grace time.Duration,
	batchSize int,
) *cleanup.Worker {
	t.Helper()

	worker, err := cleanup.New(repo, storage, slog.New(slog.NewTextHandler(io.Discard, nil)), cleanup.Config{
		Interval:     time.Hour,
		StagingGrace: grace,
		BatchSize:    batchSize,
	}, func(i int64) error { return nil })
	if err != nil {
		t.Fatalf("create cleanup worker: %v", err)
	}
	return worker
}

func runWorkerUntil(t *testing.T, worker *cleanup.Worker, passDone <-chan struct{}) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	select {
	case <-passDone:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("cleanup pass did not reach its completion signal")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run cleanup worker: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cleanup worker did not stop after cancellation")
	}
}

func TestWorkerExpiresOnlyUploadingSessionsAndCleansTerminalSessionsPastGrace(t *testing.T) {
	f := newCleanupFixture(t)
	now := time.Now().UTC()
	old := now.Add(-72 * time.Hour)

	expiredUploading := f.uploading(t, "expired-uploading", "expired-uploading.bin", 1,
		[]byte("expired uploading"), now.Add(-2*time.Hour), time.Hour)
	unexpiredUploading := f.uploading(t, "unexpired-uploading", "unexpired-uploading.bin", 1,
		[]byte("unexpired uploading"), now.Add(-time.Hour), 6*time.Hour)
	stagedExpired := f.stage(t, "staged-expired", "staged-expired.bin",
		[]byte("staged past expiry"), old, time.Hour, old.Add(30*time.Minute))
	committedOld := f.stage(t, "committed-old", "committed-old.bin",
		[]byte("committed old"), old, 12*time.Hour, old.Add(time.Minute))
	f.commit(t, committedOld, []byte("committed old"), old.Add(2*time.Minute))

	expiredOld := f.uploading(t, "expired-old", "expired-old.bin", 1,
		[]byte("expired old"), old, time.Hour)
	if count, err := f.db.Repos.UploadSessions.ExpireUploads(
		context.Background(),
		old.Add(2*time.Hour),
		10,
	); err != nil || count != 1 {
		t.Fatalf("expire old upload = (%d, %v), want (1, nil)", count, err)
	}

	supersededOld := f.uploading(t, "superseded-old", "superseded-old.bin", 1,
		[]byte("superseded content"), old, 5*24*time.Hour)
	if _, err := f.db.Repos.UploadSessions.InitUpload(
		context.Background(),
		ingestion.InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              f.sourceID,
			RelativePath:          supersededOld.RelativePath,
			ObservationGeneration: 2,
			ExpectedSize:          int64(len("new generation")),
			ExpectedSHA256:        sha256Bytes([]byte("new generation")),
		},
		old.Add(time.Hour),
		5*24*time.Hour,
	); err != nil {
		t.Fatalf("supersede old upload: %v", err)
	}

	rejectedOld := f.reject(t, "rejected-old", "rejected-old.bin",
		[]byte("rejected old"), old, 12*time.Hour, old.Add(2*time.Hour))
	committedRecent := f.stage(t, "committed-recent", "committed-recent.bin",
		[]byte("committed within grace"), now.Add(-time.Hour), 2*time.Hour, now.Add(-50*time.Minute))
	f.commit(t, committedRecent, []byte("committed within grace"), now.Add(-30*time.Minute))

	for _, session := range []ingestion.UploadSession{
		expiredUploading,
		unexpiredUploading,
		stagedExpired,
		committedOld,
		expiredOld,
		supersededOld,
		rejectedOld,
		committedRecent,
	} {
		f.seedStagingFile(t, session.ID)
	}

	repo := f.decorated.Repositories().UploadSessions
	passDone := make(chan struct{})
	var marked int
	repoDecorator := f.decorated.UploadSessions
	repoDecorator.MarkStagingDeletedFn = func(
		ctx context.Context,
		sessionID string,
		state ingestion.UploadState,
		at time.Time,
	) error {
		err := f.db.Repos.UploadSessions.MarkStagingDeleted(ctx, sessionID, state, at)
		marked++
		if marked == 4 {
			close(passDone)
		}
		return err
	}

	worker := cleanupWorker(t, repo, f.staging.FS, 24*time.Hour, 10)
	runWorkerUntil(t, worker, passDone)

	if got := f.state(t, expiredUploading); got != ingestion.UploadStateExpired {
		t.Fatalf("expired upload state = %s, want EXPIRED", got)
	}
	if got := f.state(t, unexpiredUploading); got != ingestion.UploadStateUploading {
		t.Fatalf("unexpired upload state = %s, want UPLOADING", got)
	}
	if got := f.state(t, stagedExpired); got != ingestion.UploadStateStaged {
		t.Fatalf("expired STAGED upload state = %s, want STAGED", got)
	}
	if got := f.state(t, committedOld); got != ingestion.UploadStateCommitted {
		t.Fatalf("committed upload state = %s, want COMMITTED", got)
	}
	if got := f.state(t, expiredOld); got != ingestion.UploadStateExpired {
		t.Fatalf("old expired upload state = %s, want EXPIRED", got)
	}
	if got := f.state(t, supersededOld); got != ingestion.UploadStateSuperseded {
		t.Fatalf("superseded upload state = %s, want SUPERSEDED", got)
	}
	if got := f.state(t, rejectedOld); got != ingestion.UploadStateRejected {
		t.Fatalf("rejected upload state = %s, want REJECTED", got)
	}
	if got := f.state(t, committedRecent); got != ingestion.UploadStateCommitted {
		t.Fatalf("recent committed upload state = %s, want COMMITTED", got)
	}

	for _, session := range []ingestion.UploadSession{
		expiredUploading,
		unexpiredUploading,
		stagedExpired,
		committedRecent,
	} {
		f.assertStagingExists(t, session.ID, true)
	}
	for _, session := range []ingestion.UploadSession{
		committedOld,
		expiredOld,
		supersededOld,
		rejectedOld,
	} {
		f.assertStagingExists(t, session.ID, false)
	}

	candidates, err := f.db.Repos.UploadSessions.ListStagingCleanupCandidates(
		context.Background(),
		time.Now().UTC().Add(-24*time.Hour),
		"",
		10,
	)
	if err != nil {
		t.Fatalf("list remaining old cleanup candidates: %v", err)
	}
	if len(candidates) != 0 {
		t.Fatalf("old cleanup candidates remaining = %v, want none", candidates)
	}
}

func TestWorkerMissingStagingFileIsIdempotent(t *testing.T) {
	f := newCleanupFixture(t)
	old := time.Now().UTC().Add(-72 * time.Hour)
	f.reject(t, "missing-file", "missing-file.bin",
		[]byte("no staging file"), old, 12*time.Hour, old.Add(time.Hour))

	repo := f.decorated.Repositories().UploadSessions
	firstPass := make(chan struct{})
	f.decorated.UploadSessions.MarkStagingDeletedFn = func(
		ctx context.Context,
		sessionID string,
		state ingestion.UploadState,
		at time.Time,
	) error {
		err := f.db.Repos.UploadSessions.MarkStagingDeleted(ctx, sessionID, state, at)
		close(firstPass)
		return err
	}
	worker := cleanupWorker(t, repo, f.staging.FS, 24*time.Hour, 10)
	runWorkerUntil(t, worker, firstPass)

	secondPass := make(chan struct{})
	f.decorated.UploadSessions.ListStagingCleanupCandidatesFn = func(
		ctx context.Context,
		cutoff time.Time,
		afterID string,
		limit int,
	) ([]cleanup.StagingCleanupCandidate, error) {
		rows, err := f.db.Repos.UploadSessions.ListStagingCleanupCandidates(ctx, cutoff, afterID, limit)
		if err == nil && len(rows) == 0 {
			close(secondPass)
		}
		return rows, err
	}
	runWorkerUntil(t, worker, secondPass)
}

func TestWorkerStagingRemovalFailureDoesNotMarkDeleted(t *testing.T) {
	f := newCleanupFixture(t)
	old := time.Now().UTC().Add(-72 * time.Hour)
	session := f.reject(t, "remove-failure", "remove-failure.bin",
		[]byte("remove failure"), old, 12*time.Hour, old.Add(time.Hour))
	f.seedStagingFile(t, session.ID)

	removeErr := errors.New("staging removal failed")
	storage := f.staging.Decorator()
	passDone := make(chan struct{})
	storage.RemoveFn = func(string) error {
		close(passDone)
		return removeErr
	}
	worker := cleanupWorker(t, f.decorated.Repositories().UploadSessions, storage, 24*time.Hour, 10)
	runWorkerUntil(t, worker, passDone)

	candidates, err := f.db.Repos.UploadSessions.ListStagingCleanupCandidates(
		context.Background(),
		time.Now().UTC().Add(-24*time.Hour),
		"",
		10,
	)
	if err != nil {
		t.Fatalf("list candidate after removal failure: %v", err)
	}
	if len(candidates) != 1 || candidates[0].ID != session.ID {
		t.Fatalf("candidates after removal failure = %v, want %s", candidates, session.ID)
	}
	f.assertStagingExists(t, session.ID, true)
}

func TestWorkerRetriesMarkerAfterSuccessfulRemoval(t *testing.T) {
	f := newCleanupFixture(t)
	old := time.Now().UTC().Add(-72 * time.Hour)
	session := f.reject(t, "marker-failure", "marker-failure.bin",
		[]byte("marker failure"), old, 12*time.Hour, old.Add(time.Hour))
	f.seedStagingFile(t, session.ID)

	repo := f.decorated.Repositories().UploadSessions
	markerErr := errors.New("database marker failed")
	firstPass := make(chan struct{})
	f.decorated.UploadSessions.MarkStagingDeletedFn = func(
		context.Context,
		string,
		ingestion.UploadState,
		time.Time,
	) error {
		close(firstPass)
		return markerErr
	}
	worker := cleanupWorker(t, repo, f.staging.FS, 24*time.Hour, 10)
	runWorkerUntil(t, worker, firstPass)
	f.assertStagingExists(t, session.ID, false)

	candidates, err := f.db.Repos.UploadSessions.ListStagingCleanupCandidates(
		context.Background(),
		time.Now().UTC().Add(-24*time.Hour),
		"",
		10,
	)
	if err != nil || len(candidates) != 1 {
		t.Fatalf("candidate after marker failure = %v, %v; want one candidate", candidates, err)
	}

	f.decorated.UploadSessions.MarkStagingDeletedFn = nil
	secondPass := make(chan struct{})
	f.decorated.UploadSessions.MarkStagingDeletedFn = func(
		ctx context.Context,
		sessionID string,
		state ingestion.UploadState,
		at time.Time,
	) error {
		err := f.db.Repos.UploadSessions.MarkStagingDeleted(ctx, sessionID, state, at)
		close(secondPass)
		return err
	}
	runWorkerUntil(t, worker, secondPass)

	candidates, err = f.db.Repos.UploadSessions.ListStagingCleanupCandidates(
		context.Background(),
		time.Now().UTC().Add(-24*time.Hour),
		"",
		10,
	)
	if err != nil || len(candidates) != 0 {
		t.Fatalf("candidates after marker retry = %v, %v; want none", candidates, err)
	}
}

func TestWorkerCleanupUsesBoundedKeysetBatches(t *testing.T) {
	f := newCleanupFixture(t)
	old := time.Now().UTC().Add(-72 * time.Hour)
	for i := 0; i < 5; i++ {
		f.reject(t, fmt.Sprintf("batch-%d", i), fmt.Sprintf("batch-%d.bin", i),
			[]byte(fmt.Sprintf("batch content %d", i)), old, 12*time.Hour, old.Add(time.Hour))
	}

	type page struct {
		afterID string
		limit   int
		ids     []string
	}
	var (
		mu    sync.Mutex
		pages []page
	)
	repo := f.decorated.Repositories().UploadSessions
	f.decorated.UploadSessions.ListStagingCleanupCandidatesFn = func(
		ctx context.Context,
		cutoff time.Time,
		afterID string,
		limit int,
	) ([]cleanup.StagingCleanupCandidate, error) {
		rows, err := f.db.Repos.UploadSessions.ListStagingCleanupCandidates(ctx, cutoff, afterID, limit)
		if err == nil {
			entry := page{afterID: afterID, limit: limit}
			for _, row := range rows {
				entry.ids = append(entry.ids, row.ID)
			}
			mu.Lock()
			pages = append(pages, entry)
			mu.Unlock()
		}
		return rows, err
	}

	passDone := make(chan struct{})
	marked := 0
	f.decorated.UploadSessions.MarkStagingDeletedFn = func(
		ctx context.Context,
		sessionID string,
		state ingestion.UploadState,
		at time.Time,
	) error {
		err := f.db.Repos.UploadSessions.MarkStagingDeleted(ctx, sessionID, state, at)
		marked++
		if marked == 5 {
			close(passDone)
		}
		return err
	}
	worker := cleanupWorker(t, repo, f.staging.FS, 24*time.Hour, 2)
	runWorkerUntil(t, worker, passDone)

	mu.Lock()
	defer mu.Unlock()
	if len(pages) != 3 {
		t.Fatalf("candidate query count = %d, want 3 pages", len(pages))
	}
	seen := make(map[string]struct{}, 5)
	for i, current := range pages {
		if current.limit != 2 || len(current.ids) == 0 || len(current.ids) > 2 {
			t.Fatalf("page %d = %+v, want at most 2 rows with limit 2", i, current)
		}
		if i == 0 && current.afterID != "" {
			t.Fatalf("first page cursor = %q, want empty", current.afterID)
		}
		if i > 0 && current.afterID != pages[i-1].ids[len(pages[i-1].ids)-1] {
			t.Fatalf("page %d cursor = %q, want previous page's last ID", i, current.afterID)
		}
		for _, id := range current.ids {
			if _, duplicate := seen[id]; duplicate {
				t.Fatalf("candidate %s was returned more than once", id)
			}
			seen[id] = struct{}{}
		}
	}
	if len(seen) != 5 {
		t.Fatalf("unique candidates processed = %d, want 5", len(seen))
	}
}

func TestWorkerRunPerformsInitialPass(t *testing.T) {
	f := newCleanupFixture(t)
	old := time.Now().UTC().Add(-72 * time.Hour)
	session := f.reject(t, "initial-pass", "initial-pass.bin",
		[]byte("initial pass"), old, 12*time.Hour, old.Add(time.Hour))
	f.seedStagingFile(t, session.ID)

	passDone := make(chan struct{})
	f.decorated.UploadSessions.MarkStagingDeletedFn = func(
		ctx context.Context,
		sessionID string,
		state ingestion.UploadState,
		at time.Time,
	) error {
		err := f.db.Repos.UploadSessions.MarkStagingDeleted(ctx, sessionID, state, at)
		close(passDone)
		return err
	}
	worker := cleanupWorker(t, f.decorated.Repositories().UploadSessions, f.staging.FS, 24*time.Hour, 10)
	runWorkerUntil(t, worker, passDone)
	f.assertStagingExists(t, session.ID, false)
}

type blockingCleanupRepository struct {
	entered chan struct{}
}

func (r *blockingCleanupRepository) ExpireUploads(ctx context.Context, _ time.Time, _ int) (int, error) {
	close(r.entered)
	<-ctx.Done()
	return 0, ctx.Err()
}

func (*blockingCleanupRepository) ListStagingCleanupCandidates(
	context.Context,
	time.Time,
	string,
	int,
) ([]cleanup.StagingCleanupCandidate, error) {
	return nil, nil
}

func (*blockingCleanupRepository) MarkStagingDeleted(
	context.Context,
	string,
	ingestion.UploadState,
	time.Time,
) error {
	return nil
}

func TestWorkerRunStopsPromptlyWhenContextIsCanceled(t *testing.T) {
	storage := testutil.NewStaging(t)
	repo := &blockingCleanupRepository{entered: make(chan struct{})}
	worker := cleanupWorker(t, repo, storage.FS, 0, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	select {
	case <-repo.entered:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("worker did not begin its initial pass")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("worker returned error after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop promptly after cancellation")
	}
}

func sha256Bytes(content []byte) []byte {
	hash := sha256.Sum256(content)
	return hash[:]
}
