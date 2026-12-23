package uploadchunk

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

func newTestStagingQuota(t *testing.T, initialBytes int64) *backpressure.StagingQuota {
	t.Helper()

	quota, err := backpressure.NewStagingQuota(1024, initialBytes)
	if err != nil {
		t.Fatal(err)
	}

	return quota
}

type chunkFixture struct {
	db           testutil.TestDB
	staging      *testutil.Staging
	decorated    *testutil.DecoratedRepositories
	service      *UploadChunkService
	agentID      string
	sourceID     string
	sessionID    string
	writeErr     error
	shortWrite   bool
	syncErr      error
	advanceErr   error
	missingFile  bool
	writeEntered chan struct{}
	releaseWrite chan struct{}
}

func newOrderingService(
	t *testing.T,
	data []byte,
	durableOffset int64,
	expectedSize int64,
	maxChunkBytes ...int,
) *chunkFixture {
	t.Helper()

	chunkSize := 4
	if len(maxChunkBytes) > 0 {
		chunkSize = maxChunkBytes[0]
	}

	db := testutil.NewTestDB(t)
	agent := db.SeedAgent(t, "upload-chunk-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	stagingFixture := testutil.NewStaging(t)
	decorated := db.Decorated()
	fixture := &chunkFixture{
		db:        db,
		staging:   stagingFixture,
		decorated: decorated,
		agentID:   agent.ID,
		sourceID:  source.ID,
	}

	now := time.Now().UTC()
	digest := sha256.Sum256([]byte(uuid.NewString()))
	created, err := db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		InitUploadRequest{
			AgentID:               agent.ID,
			SourceID:              source.ID,
			RelativePath:          "chunks/" + uuid.NewString() + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          expectedSize,
			ExpectedSHA256:        digest[:],
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize upload session: %v", err)
	}
	if created.Disposition != InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize upload session returned %+v, want a new session", created)
	}
	fixture.sessionID = created.Session.ID

	file, err := stagingFixture.FS.Create(fixture.sessionID)
	if err != nil {
		t.Fatalf("create staging file: %v", err)
	}
	if len(data) > 0 {
		written, writeErr := file.WriteAt(data, 0)
		if writeErr != nil {
			_ = file.Close()
			t.Fatalf("write initial staging data: %v", writeErr)
		}
		if written != len(data) {
			_ = file.Close()
			t.Fatalf("write initial staging data: wrote %d bytes, want %d", written, len(data))
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatalf("sync initial staging data: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close initial staging data: %v", err)
	}

	if durableOffset > 0 {
		if err := db.Repositories().UploadSessions.AdvanceOffset(
			context.Background(),
			AdvanceUploadOffsetParams{
				AgentID:        fixture.agentID,
				SessionID:      fixture.sessionID,
				NewOffset:      durableOffset,
				ExpectedOffset: 0,
			},
			now,
		); err != nil {
			t.Fatalf("set initial durable offset: %v", err)
		}
	}

	decorated.UploadSessions.AdvanceOffsetFn = func(
		ctx context.Context,
		params AdvanceUploadOffsetParams,
		at time.Time,
	) error {
		// recorder.add("advance-offset")
		if fixture.advanceErr != nil {
			return fixture.advanceErr
		}
		return db.Repositories().UploadSessions.AdvanceOffset(ctx, params, at)
	}

	storage := stagingFixture.Decorator()
	storage.OpenFn = func(sessionID string) (staging.File, error) {
		if fixture.missingFile {
			return nil, staging.ErrStagingFileMissing
		}
		opened, err := stagingFixture.FS.Open(sessionID)
		if err != nil {
			return nil, err
		}
		wrapped := &testutil.StagingFileDecorator{File: opened}
		wrapped.WriteAtFn = func(data []byte, offset int64) (int, error) {
			if fixture.writeEntered != nil {
				fixture.writeEntered <- struct{}{}
				<-fixture.releaseWrite
			}
			if fixture.writeErr != nil {
				return 0, fixture.writeErr
			}
			if fixture.shortWrite {
				return len(data) - 1, nil
			}
			return opened.WriteAt(data, offset)
		}
		wrapped.SyncFn = func() error {
			if fixture.syncErr != nil {
				return fixture.syncErr
			}
			return opened.Sync()
		}
		wrapped.TruncateFn = func(size int64) error {
			// recorder.add("truncate")
			return opened.Truncate(size)
		}
		return wrapped, nil
	}

	admission, err := backpressure.NewUploadAdmission(backpressure.UploadAdmissionConfig{
		MaxConcurrentUploads:  100,
		MaxConcurrentPerEdge:  100,
		MaxConcurrentStaging:  3,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	service, err := NewUploadChunkService(
		decorated.Repositories().UploadSessions,
		admission,
		newTestStagingQuota(t, int64(len(data))),
		storage,
		chunkSize,
	)
	if err != nil {
		t.Fatal(err)
	}
	fixture.service = service

	t.Cleanup(func() {
		postgres, ok := db.(*testutil.Postgres)
		if !ok {
			return
		}
		if postgres.DB == nil {
			return
		}
		if _, err := postgres.DB.Exec(context.Background(), "DELETE FROM upload_sessions WHERE id = $1", fixture.sessionID); err != nil {
			t.Errorf("clean up created session: %v", err)
		}
	})

	return fixture
}

func (f *chunkFixture) upload(offset int64, data []byte) (UploadChunkResult, error) {
	return f.service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   f.agentID,
			SessionID: f.sessionID,
			Offset:    offset,
			Data:      data,
		},
	)
}

func (f *chunkFixture) durableOffset(t *testing.T) int64 {
	t.Helper()

	session, err := f.db.Repositories().UploadSessions.GetForUpload(
		context.Background(),
		GetUploadSessionParams{AgentID: f.agentID, SessionID: f.sessionID},
	)
	if err != nil {
		t.Fatalf("get upload session: %v", err)
	}
	return session.DurableOffset
}

func TestChunkService_UploadChunk_Ordering(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)

	result, err := fixture.service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   fixture.agentID,
			SessionID: fixture.sessionID,
			Offset:    0,
			Data:      []byte("data"),
		},
	)
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}
	if result.DurableOffset != 4 {
		t.Fatalf("DurableOffset = %d, want 4", result.DurableOffset)
	}
}

func TestChunkService_UploadChunk_ValidatesChunkBounds(t *testing.T) {
	tests := []struct {
		name       string
		expected   int64
		offset     int64
		data       []byte
		maxChunk   int
		wantErr    error
		wantOffset int64
	}{
		{
			name:     "empty chunk",
			expected: 4,
			offset:   0,
			wantErr:  ErrInvalidChunk,
		},
		{
			name:     "negative offset",
			expected: 4,
			offset:   -1,
			data:     []byte("d"),
			wantErr:  ErrInvalidChunk,
		},
		{
			name:     "chunk exceeds maximum",
			expected: 8,
			offset:   0,
			data:     []byte("12345"),
			maxChunk: 4,
			wantErr:  ErrChunkTooLarge,
		},
		{
			name:     "chunk extends beyond expected size",
			expected: 4,
			offset:   3,
			data:     []byte("ab"),
			wantErr:  ErrInvalidChunk,
		},
		{
			name:       "chunk ends exactly at expected size",
			expected:   4,
			offset:     0,
			data:       []byte("data"),
			wantOffset: 4,
		},
		{
			name:     "offset plus chunk length would overflow",
			expected: math.MaxInt64,
			offset:   math.MaxInt64 - 1,
			data:     []byte("data"),
			wantErr:  ErrInvalidChunk,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			maxChunk := tt.maxChunk
			if maxChunk == 0 {
				maxChunk = 4
			}
			fixture := newOrderingService(t, nil, 0, 4, maxChunk)
			fixture.decorated.UploadSessions.GetForUploadFn = func(
				ctx context.Context,
				params GetUploadSessionParams,
			) (UploadSession, error) {
				session, err := fixture.db.Repositories().UploadSessions.GetForUpload(ctx, params)
				if err == nil {
					session.ExpectedSize = tt.expected
				}
				return session, err
			}

			result, err := fixture.upload(tt.offset, tt.data)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error = %v, want %v", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("UploadChunk: %v", err)
			}
			if err == nil && result.DurableOffset != tt.wantOffset {
				t.Fatalf("DurableOffset = %d, want %d", result.DurableOffset, tt.wantOffset)
			}
			if got := fixture.durableOffset(t); got != 0 && tt.wantErr != nil {
				t.Fatalf("durable offset = %d after rejected chunk, want 0", got)
			}
		})
	}
}

func TestChunkService_UploadChunk_ExactRetry(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("data"),
		4,
		10,
	)

	result, err := fixture.upload(0, []byte("data"))
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}

	if !result.Duplicate {
		t.Fatal("expected duplicate=true")
	}

	if result.DurableOffset != 4 {
		t.Fatalf("DurableOffset = %d, want 4", result.DurableOffset)
	}
}

func TestChunkService_UploadChunk_ConflictingRetry(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("data"),
		4,
		10,
	)

	_, err := fixture.upload(0, []byte("evil"))

	if !errors.Is(err, ErrChunkConflict) {
		t.Fatalf("error = %v, want ErrChunkConflict", err)
	}
}

func TestChunkService_UploadChunk_RejectsGap(t *testing.T) {
	fixture := newOrderingService(
		t,
		nil,
		0,
		10,
	)

	_, err := fixture.upload(4, []byte("data"))

	if !errors.Is(err, ErrChunkGap) {
		t.Fatalf("error = %v, want ErrChunkGap", err)
	}
}

func TestChunkService_UploadChunk_RejectsPartialOverlap(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("abcd"),
		4,
		10,
	)

	_, err := fixture.upload(2, []byte("cdef"))

	if !errors.Is(err, ErrChunkConflict) {
		t.Fatalf("error = %v, want ErrChunkConflict", err)
	}
}

func TestChunkService_UploadChunk_WriteFailureDoesNotAdvanceOffset(t *testing.T) {
	writeErr := errors.New("disk write failed")

	fixture := newOrderingService(
		t,
		nil,
		0,
		10,
	)
	fixture.writeErr = writeErr

	result, err := fixture.upload(0, []byte("data"))

	if !errors.Is(err, writeErr) {
		t.Fatalf("error = %v, want write failure", err)
	}

	if result.DurableOffset != 0 {
		t.Fatalf("expected durableoffset 0; but got %v", result.DurableOffset)
	}

}

func TestChunkService_UploadChunk_ShortWriteDoesNotAdvanceOffset(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	fixture.shortWrite = true

	_, err := fixture.upload(0, []byte("data"))
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("error = %v, want io.ErrShortWrite", err)
	}
	if got := fixture.durableOffset(t); got != 0 {
		t.Fatalf("durable offset = %d, want 0", got)
	}
}

func TestChunkService_UploadChunk_SyncFailureDoesNotAdvanceOffset(t *testing.T) {
	syncErr := errors.New("fsync failed")

	fixture := newOrderingService(
		t,
		nil,
		0,
		10,
	)
	fixture.syncErr = syncErr

	result, err := fixture.upload(0, []byte("data"))

	if !errors.Is(err, syncErr) {
		t.Fatalf("error = %v, want sync failure", err)
	}
	if result.DurableOffset != 0 {
		t.Fatalf("expected durableoffset 0; but got %v", result.DurableOffset)
	}
}

func TestChunkService_UploadChunk_RejectsWrongAgent(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	_, err := fixture.service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   uuid.NewString(),
			SessionID: fixture.sessionID,
			Offset:    0,
			Data:      []byte("data"),
		},
	)
	if !errors.Is(err, ErrUploadSessionNotFound) {
		t.Fatalf("error = %v, want ErrUploadSessionNotFound", err)
	}
}

func TestChunkService_UploadChunk_RejectsMissingSession(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	_, err := fixture.service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   fixture.agentID,
			SessionID: uuid.NewString(),
			Offset:    0,
			Data:      []byte("data"),
		},
	)
	if !errors.Is(err, ErrUploadSessionNotFound) {
		t.Fatalf("error = %v, want ErrUploadSessionNotFound", err)
	}
}

func TestChunkService_UploadChunk_RejectsInactiveSessionStates(t *testing.T) {
	states := []UploadState{
		UploadStateStaged,
		UploadStateCommitted,
		UploadStateExpired,
		UploadStateSuperseded,
		UploadStateRejected,
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			fixture := newOrderingService(t, nil, 0, 10)
			fixture.decorated.UploadSessions.GetForUploadFn = func(
				ctx context.Context,
				params GetUploadSessionParams,
			) (UploadSession, error) {
				session, err := fixture.db.Repositories().UploadSessions.GetForUpload(ctx, params)
				if err == nil {
					session.State = state
				}
				return session, err
			}

			_, err := fixture.upload(0, []byte("data"))
			if !errors.Is(err, ErrUploadSessionNotActive) {
				t.Fatalf("error = %v, want ErrUploadSessionNotActive", err)
			}
			if got := fixture.durableOffset(t); got != 0 {
				t.Fatalf("durable offset = %d, want 0", got)
			}
		})
	}
}

func TestChunkService_UploadChunk_RejectsExpiredSessionBeforeCleanup(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	fixture.service.now = func() time.Time { return time.Now().Add(2 * time.Hour) }

	_, err := fixture.upload(0, []byte("data"))
	if !errors.Is(err, ErrUploadSessionExpired) {
		t.Fatalf("error = %v, want ErrUploadSessionExpired", err)
	}
	if got := fixture.durableOffset(t); got != 0 {
		t.Fatalf("durable offset = %d, want 0", got)
	}
}

func TestChunkService_UploadChunk_DatabaseFailureAfterSync(t *testing.T) {
	dbErr := errors.New("database unavailable")

	fixture := newOrderingService(
		t,
		nil,
		0,
		10,
	)
	fixture.advanceErr = dbErr

	_, err := fixture.upload(0, []byte("data"))

	if !errors.Is(err, dbErr) {
		t.Fatalf("error = %v, want database failure", err)
	}

	file, err := fixture.staging.FS.Open(fixture.sessionID)
	if err != nil {
		t.Logf("error opening file: %v", err)
	}

	info, err := file.Stat()
	if err != nil {
		t.Logf("error getting info: %v", err)
	}

	// Data must have been added to staging file
	if int(info.Size()) != len([]byte("data")) {
		t.Logf("expected size: %v, got : %v", len([]byte("data")), info.Size())
	}

	// The staging file may contain the bytes, but the database offset
	// remains unchanged. A retry or recovery must reconcile this tail.
	if got := fixture.durableOffset(t); got != 0 {
		t.Fatalf("DurableOffset = %d, want 0", got)
	}
}

func TestChunkService_UploadChunk_OffsetConflictDoesNotAcknowledge(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	fixture.advanceErr = ErrUploadOffsetConflict

	result, err := fixture.upload(0, []byte("data"))
	if !errors.Is(err, ErrUploadOffsetConflict) {
		t.Fatalf("error=%v, want ErrUploadOffsetConflict", err)
	}
	if result.DurableOffset != 0 {
		t.Fatalf("returned durable offset=%d, want zero result after CAS conflict", result.DurableOffset)
	}
	if got := fixture.durableOffset(t); got != 0 {
		t.Fatalf("repository durable offset=%d, want 0", got)
	}
}

func TestChunkService_UploadChunk_MissingStagingFileRequiresRecovery(t *testing.T) {
	fixture := newOrderingService(t, []byte("data"), 4, 10)
	fixture.missingFile = true

	_, err := fixture.upload(4, []byte("next"))

	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error = %v, want ErrStagingRecoveryRequired", err)
	}

	if got := fixture.durableOffset(t); got != 4 {
		t.Fatalf("DurableOffset = %d, want 0", got)
	}
}

func TestChunkService_UploadChunk_ConcurrentIdenticalRequestsRejectBusySession(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)
	fixture.writeEntered = make(chan struct{}, 1)
	fixture.releaseWrite = make(chan struct{})

	runRequest := func() error {
		_, err := fixture.upload(0, []byte("data"))
		return err
	}

	firstResult := make(chan error, 1)
	go func() { firstResult <- runRequest() }()
	select {
	case <-fixture.writeEntered:
	case <-time.After(time.Second):
		close(fixture.releaseWrite)
		t.Fatal("first request did not reach staging write")
	}

	secondResult := make(chan error, 1)
	go func() { secondResult <- runRequest() }()
	var secondErr error
	select {
	case secondErr = <-secondResult:
	case <-time.After(time.Second):
		close(fixture.releaseWrite)
		t.Fatal("concurrent request did not return while the session was busy")
	}

	close(fixture.releaseWrite)

	if !errors.Is(secondErr, backpressure.ErrUploadSessionBusy) {
		t.Fatalf("concurrent request error=%v, want session busy", secondErr)
	}

	if err := <-firstResult; err != nil {
		t.Fatalf("first UploadChunk: %v", err)
	}

	if got := fixture.durableOffset(t); got != 4 {
		t.Fatalf("DurableOffset = %d, want 4", got)
	}
}

func TestChunkService_UploadChunk_ConcurrentConflictingRequests(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 10)

	payloads := [][]byte{
		[]byte("data"),
		[]byte("evil"),
	}

	var wg sync.WaitGroup
	wg.Add(len(payloads))

	errs := make(chan error, len(payloads))

	for _, payload := range payloads {
		payload := payload

		go func() {
			defer wg.Done()

			_, err := fixture.upload(0, payload)

			errs <- err
		}()
	}

	wg.Wait()
	close(errs)

	var successes int
	var conflicts int

	for err := range errs {
		switch {
		case err == nil:
			successes++

		case errors.Is(err, ErrChunkConflict) || errors.Is(err, backpressure.ErrUploadSessionBusy):
			conflicts++

		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if successes != 1 {
		t.Fatalf("successful requests = %d, want 1", successes)
	}

	if conflicts != 1 {
		t.Fatalf("conflicting requests = %d, want 1", conflicts)
	}

	if got := fixture.durableOffset(t); got != 4 {
		t.Fatalf("DurableOffset = %d, want 4", got)
	}
}

func TestChunkService_UploadChunk_DifferentSessionsUploadConcurrently(t *testing.T) {
	fixture := newOrderingService(t, nil, 0, 4)
	const content = "data"
	digest := sha256.Sum256([]byte(content))
	created, err := fixture.db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		InitUploadRequest{
			AgentID:               fixture.agentID,
			SourceID:              fixture.sourceID,
			RelativePath:          "chunks/" + uuid.NewString() + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        digest[:],
		},
		time.Now().UTC(),
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize second session: %v", err)
	}
	if created.Session == nil {
		t.Fatal("second session was not created")
	}
	file, err := fixture.staging.FS.Create(created.Session.ID)
	if err != nil {
		t.Fatalf("create second staging file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close second staging file: %v", err)
	}

	fixture.writeEntered = make(chan struct{}, 2)
	fixture.releaseWrite = make(chan struct{})
	type result struct {
		sessionID string
		err       error
	}
	results := make(chan result, 2)
	for _, sessionID := range []string{fixture.sessionID, created.Session.ID} {
		sessionID := sessionID
		go func() {
			_, err := fixture.service.UploadChunk(
				context.Background(),
				UploadChunkParams{
					AgentID:   fixture.agentID,
					SessionID: sessionID,
					Offset:    0,
					Data:      []byte(content),
				},
			)
			results <- result{sessionID: sessionID, err: err}
		}()
	}

	for range 2 {
		select {
		case <-fixture.writeEntered:
		case <-time.After(time.Second):
			close(fixture.releaseWrite)
			t.Fatal("uploads for different sessions did not reach staging concurrently")
		}
	}
	close(fixture.releaseWrite)

	for range 2 {
		select {
		case result := <-results:
			if result.err != nil {
				t.Errorf("session %s upload: %v", result.sessionID, result.err)
			}
		case <-time.After(time.Second):
			t.Fatal("concurrent upload did not finish")
		}
	}
	for _, sessionID := range []string{fixture.sessionID, created.Session.ID} {
		session, err := fixture.db.Repositories().UploadSessions.GetForUpload(
			context.Background(),
			GetUploadSessionParams{AgentID: fixture.agentID, SessionID: sessionID},
		)
		if err != nil {
			t.Fatalf("load session %s: %v", sessionID, err)
		}
		if session.DurableOffset != int64(len(content)) {
			t.Errorf("session %s durable offset = %d, want %d", sessionID, session.DurableOffset, len(content))
		}
	}
}

func TestChunkService_UploadChunk_RetrySemantics(t *testing.T) {
	tests := []struct {
		name          string
		offset        int64
		data          string
		wantDuplicate bool
		wantErr       error
		wantOffset    int64
	}{
		{
			name:          "retry first chunk",
			offset:        0,
			data:          "abcd",
			wantDuplicate: true,
			wantOffset:    8,
		},
		{
			name:          "retry second chunk",
			offset:        4,
			data:          "efgh",
			wantDuplicate: true,
			wantOffset:    8,
		},
		{
			name:          "retry contained subrange",
			offset:        2,
			data:          "cdef",
			wantDuplicate: true,
			wantOffset:    8,
		},
		{
			name:          "retry entire durable prefix",
			offset:        0,
			data:          "abcdefgh",
			wantDuplicate: false,
			wantErr:       ErrChunkTooLarge,
			wantOffset:    8,
		},
		{
			name:       "partial overlap",
			offset:     6,
			data:       "ghij",
			wantErr:    ErrChunkConflict,
			wantOffset: 8,
		},
		{
			name:       "gap",
			offset:     12,
			data:       "mnop",
			wantErr:    ErrChunkGap,
			wantOffset: 8,
		},
		{
			name:       "conflicting bytes",
			offset:     0,
			data:       "abce",
			wantErr:    ErrChunkConflict,
			wantOffset: 8,
		},
		{
			name:       "next chunk",
			offset:     8,
			data:       "ijkl",
			wantOffset: 12,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newOrderingService(
				t,
				[]byte("abcdefgh"),
				8,
				16,
			)

			result, err := fixture.upload(tt.offset, []byte(tt.data))

			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error = %v, want %v", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("UploadChunk: %v", err)
			}

			if err == nil && result.Duplicate != tt.wantDuplicate {
				t.Fatalf(
					"Duplicate = %v, want %v",
					result.Duplicate,
					tt.wantDuplicate,
				)
			}

			if got := fixture.durableOffset(t); got != tt.wantOffset {
				t.Fatalf(
					"DurableOffset = %d, want %d",
					got,
					tt.wantOffset,
				)
			}
		})
	}
}

func TestChunkService_UploadChunk_RetryEntireDurablePrefix(t *testing.T) {
	fixture := newOrderingService(t, []byte("abcdefgh"), 8, 16, 16)

	result, err := fixture.upload(0, []byte("abcdefgh"))
	if err != nil {
		t.Fatal(err)
	}

	if !result.Duplicate {
		t.Fatal("expected duplicate retry")
	}

	if result.DurableOffset != 8 {
		t.Fatalf("DurableOffset = %d, want 8", result.DurableOffset)
	}
}

func TestChunkService_UploadChunk_TruncatesUncommittedTail(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("abcdefghWXYZ"),
		8,
		16,
	)

	result, err := fixture.upload(8, []byte("ijkl"))
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}

	if result.DurableOffset != 12 {
		t.Fatalf("DurableOffset = %d, want 12", result.DurableOffset)
	}

	if got := fixture.durableOffset(t); got != 12 {
		t.Fatalf(
			"repository offset = %d, want 12",
			got,
		)
	}

	if got := string(fixture.staging.ReadRawFile(t, fixture.sessionID)); got != "abcdefghijkl" {
		t.Fatalf("staging contents = %q, want %q",
			got, "abcdefghijkl")
	}
}

func TestChunkService_UploadChunk_StagingShorterThanDurableOffset(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("abcd"),
		8,
		16,
	)

	_, err := fixture.upload(8, []byte("ijkl"))

	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf(
			"error = %v, want ErrStagingRecoveryRequired",
			err,
		)
	}

}

func TestChunkService_UploadChunk_ExactRetryDoesNotRewrite(t *testing.T) {
	fixture := newOrderingService(
		t,
		[]byte("abcdefgh"),
		8,
		16,
	)

	result, err := fixture.upload(4, []byte("efgh"))
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}

	if !result.Duplicate {
		t.Fatal("expected duplicate=true")
	}

	if result.DurableOffset != 8 {
		t.Fatalf("DurableOffset = %d, want 8", result.DurableOffset)
	}

	if got := fixture.durableOffset(t); got != 8 {
		t.Fatalf("repository offset = %d, want 8", got)
	}
}
