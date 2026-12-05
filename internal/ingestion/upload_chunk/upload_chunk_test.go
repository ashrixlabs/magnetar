package upload_chunk

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

func newTestStagingQuota(t *testing.T) *backpressure.StagingQuota {
	t.Helper()

	quota, err := backpressure.NewStagingQuota(1024, 4)
	if err != nil {
		t.Fatal(err)
	}

	return quota
}

type orderingRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *orderingRecorder) add(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *orderingRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

type orderingFile struct {
	recorder *orderingRecorder
	data     []byte

	// Add to orderingFile:
	writeErr     error
	syncErr      error
	writeEntered chan struct{}
	releaseWrite chan struct{}
}

func (f *orderingFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(f.data)) {
		return 0, os.ErrNotExist
	}

	n := copy(p, f.data[off:])
	return n, nil
}

func (f *orderingFile) WriteAt(p []byte, off int64) (int, error) {
	f.recorder.add("write")

	if f.writeEntered != nil {
		f.writeEntered <- struct{}{}
		<-f.releaseWrite
	}

	if f.writeErr != nil {
		return 0, f.writeErr
	}

	end := int(off) + len(p)
	if end > len(f.data) {
		f.data = append(f.data, make([]byte, end-len(f.data))...)
	}

	return copy(f.data[int(off):end], p), nil
}

func (f *orderingFile) Sync() error {
	f.recorder.add("sync")
	return f.syncErr
}

func (f *orderingFile) Truncate(size int64) error {
	f.recorder.add("truncate")

	if size < 0 {
		return errors.New("negative truncate size")
	}

	if int(size) < len(f.data) {
		f.data = f.data[:size]
	} else if int(size) > len(f.data) {
		f.data = append(f.data, make([]byte, int(size)-len(f.data))...)
	}

	return nil
}

func (f *orderingFile) Stat() (os.FileInfo, error) {
	return orderingFileInfo{size: int64(len(f.data))}, nil
}

func (f *orderingFile) Close() error {
	return nil
}

type orderingFileInfo struct {
	size int64
}

func (i orderingFileInfo) Name() string       { return "staging" }
func (i orderingFileInfo) Size() int64        { return i.size }
func (i orderingFileInfo) Mode() os.FileMode  { return 0600 }
func (i orderingFileInfo) ModTime() time.Time { return time.Time{} }
func (i orderingFileInfo) IsDir() bool        { return false }
func (i orderingFileInfo) Sys() any           { return nil }

type orderingStorage struct {
	file     *orderingFile
	recorder *orderingRecorder
}

func (s *orderingStorage) Create(string) (staging.File, error) {
	s.recorder.add("create")
	return s.file, nil
}

func (s *orderingStorage) Open(string) (staging.File, error) {
	s.recorder.add("open")
	return s.file, nil
}

func (s *orderingStorage) Remove(string) error       { return nil }
func (s *orderingStorage) Close() error              { return nil }
func (s *orderingStorage) TotalSize() (int64, error) { return 0, nil }

type orderingRepo struct {
	recorder *orderingRecorder
	session  UploadSession

	// Add to orderingRepo:
	advanceErr error
}

// ListStaged implements [ingestion.UploadRepository].
func (r *orderingRepo) ListStaged(ctx context.Context, limit int) ([]UploadSession, error) {
	panic("unimplemented")
}

func (r *orderingRepo) GetForUpload(
	_ context.Context,
	_ GetUploadSessionParams,
) (UploadSession, error) {
	r.recorder.add("get-session")
	return r.session, nil
}

func (r *orderingRepo) AdvanceOffset(
	_ context.Context,
	params AdvanceUploadOffsetParams,
	_ time.Time,
) error {
	r.recorder.add("advance-offset")

	if r.advanceErr != nil {
		return r.advanceErr
	}

	r.session.DurableOffset = params.NewOffset
	return nil
}

func (r *orderingRepo) InitUpload(ctx context.Context, req InitUploadRequest, now time.Time, sessionTTL time.Duration) (InitUploadResult, error) {
	return InitUploadResult{}, nil
}

func (r *orderingRepo) MarkStaged(ctx context.Context, params MarkUploadStagedParams, now time.Time) error {
	return nil
}
func (r *orderingRepo) MarkRejected(ctx context.Context, params MarkUploadStagedParams, now time.Time) error {
	return nil
}

func TestChunkService_UploadChunk_Ordering(t *testing.T) {
	recorder := &orderingRecorder{}

	file := &orderingFile{recorder: recorder}

	storage := &orderingStorage{
		file:     file,
		recorder: recorder,
	}

	repo := &orderingRepo{
		recorder: recorder,
		session: UploadSession{
			ID:            "session",
			AgentID:       "agent",
			State:         UploadStateUploading,
			ExpectedSize:  10,
			DurableOffset: 0,
			ExpiresAt:     time.Now().Add(time.Hour),
		},
	}

	a, err := backpressure.NewUploadAdmission(backpressure.UploadAdmissionConfig{
		MaxConcurrentUploads:  2,
		MaxConcurrentPerAgent: 1,
		MaxConcurrentStaging:  1,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	service, err := NewUploadChunkService(repo, a, newTestStagingQuota(t), storage, 4)
	if err != nil {
		t.Fatal(err)
	}

	result, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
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

	got := recorder.snapshot()

	want := []string{
		"get-session",
		"open",
		"write",
		"sync",
		"advance-offset",
	}

	if len(got) != len(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event[%d] = %q, want %q; events = %v",
				i, got[i], want[i], got)
		}
	}
}

func newOrderingService(
	t *testing.T,
	data []byte,
	durableOffset int64,
	expectedSize int64,
) (*UploadChunkService, *orderingRepo, *orderingFile, *orderingRecorder) {
	t.Helper()

	recorder := &orderingRecorder{}
	file := &orderingFile{
		recorder: recorder,
		data:     append([]byte(nil), data...),
	}

	storage := &orderingStorage{
		file:     file,
		recorder: recorder,
	}

	repo := &orderingRepo{
		recorder: recorder,
		session: UploadSession{
			ID:            "session",
			AgentID:       "agent",
			State:         UploadStateUploading,
			ExpectedSize:  expectedSize,
			DurableOffset: durableOffset,
			ExpiresAt:     time.Now().Add(time.Hour),
		},
	}
	a, err := backpressure.NewUploadAdmission(backpressure.UploadAdmissionConfig{
		MaxConcurrentUploads:  100,
		MaxConcurrentPerAgent: 100,
		MaxConcurrentStaging:  3,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	service, err := NewUploadChunkService(repo, a, newTestStagingQuota(t), storage, 4)
	if err != nil {
		t.Fatal(err)
	}

	return service, repo, file, recorder
}

func TestChunkService_UploadChunk_ExactRetry(t *testing.T) {
	service, _, _, _ := newOrderingService(
		t,
		[]byte("data"),
		4,
		10,
	)

	result, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("data"),
		},
	)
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
	service, _, _, recorder := newOrderingService(
		t,
		[]byte("data"),
		4,
		10,
	)

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("evil"),
		},
	)

	if !errors.Is(err, ErrChunkConflict) {
		t.Fatalf("error = %v, want ErrChunkConflict", err)
	}

	for _, event := range recorder.snapshot() {
		if event == "advance-offset" {
			t.Fatal("conflicting retry must not advance offset")
		}
	}
}

func TestChunkService_UploadChunk_RejectsGap(t *testing.T) {
	service, _, _, recorder := newOrderingService(
		t,
		nil,
		0,
		10,
	)

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    4,
			Data:      []byte("data"),
		},
	)

	if !errors.Is(err, ErrChunkGap) {
		t.Fatalf("error = %v, want ErrChunkGap", err)
	}

	for _, event := range recorder.snapshot() {
		if event == "write" || event == "advance-offset" {
			t.Fatalf("gap request performed forbidden operation: %v", recorder.snapshot())
		}
	}
}

func TestChunkService_UploadChunk_RejectsPartialOverlap(t *testing.T) {
	service, _, _, recorder := newOrderingService(
		t,
		[]byte("abcd"),
		4,
		10,
	)

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    2,
			Data:      []byte("cdef"),
		},
	)

	if !errors.Is(err, ErrChunkConflict) {
		t.Fatalf("error = %v, want ErrChunkConflict", err)
	}

	for _, event := range recorder.snapshot() {
		if event == "advance-offset" {
			t.Fatal("partial overlap must not advance offset")
		}
	}
}

func serviceTestFile(service *UploadChunkService) *orderingFile {
	return service.staging.(*orderingStorage).file
}

func serviceTestRepo(service *UploadChunkService) *orderingRepo {
	return service.repo.(*orderingRepo)
}

type missingOrderingStorage struct {
	recorder *orderingRecorder
}

func (s *missingOrderingStorage) Create(string) (staging.File, error) {
	s.recorder.add("create")
	return nil, errors.New("unexpected Create")
}

func (s *missingOrderingStorage) Open(string) (staging.File, error) {
	s.recorder.add("open")
	return nil, staging.ErrStagingFileMissing
}

func (s *missingOrderingStorage) Remove(string) error       { return nil }
func (s *missingOrderingStorage) Close() error              { return nil }
func (s *missingOrderingStorage) TotalSize() (int64, error) { return 0, nil }

func TestChunkService_UploadChunk_WriteFailureDoesNotAdvanceOffset(t *testing.T) {
	writeErr := errors.New("disk write failed")

	service, _, _, recorder := newOrderingService(
		t,
		nil,
		0,
		10,
	)

	// Inject the failure into the staging file.
	// This test is in package services, so the fake is directly accessible.
	file := serviceTestFile(service)
	file.writeErr = writeErr

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("data"),
		},
	)

	if !errors.Is(err, writeErr) {
		t.Fatalf("error = %v, want write failure", err)
	}

	assertNoEvent(t, recorder, "advance-offset")
}

func TestChunkService_UploadChunk_SyncFailureDoesNotAdvanceOffset(t *testing.T) {
	syncErr := errors.New("fsync failed")

	service, _, _, recorder := newOrderingService(
		t,
		nil,
		0,
		10,
	)

	file := serviceTestFile(service)
	file.syncErr = syncErr

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("data"),
		},
	)

	if !errors.Is(err, syncErr) {
		t.Fatalf("error = %v, want sync failure", err)
	}

	assertNoEvent(t, recorder, "advance-offset")
}

func TestChunkService_UploadChunk_DatabaseFailureAfterSync(t *testing.T) {
	dbErr := errors.New("database unavailable")

	service, _, _, recorder := newOrderingService(
		t,
		nil,
		0,
		10,
	)

	repo := serviceTestRepo(service)
	repo.advanceErr = dbErr

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("data"),
		},
	)

	if !errors.Is(err, dbErr) {
		t.Fatalf("error = %v, want database failure", err)
	}

	events := recorder.snapshot()
	assertEventOrder(t, events, "write", "sync", "advance-offset")

	// The staging file may contain the bytes, but the database offset
	// remains unchanged. A retry or recovery must reconcile this tail.
	if repo.session.DurableOffset != 0 {
		t.Fatalf("DurableOffset = %d, want 0", repo.session.DurableOffset)
	}
}

func TestChunkService_UploadChunk_MissingStagingFileRequiresRecovery(t *testing.T) {
	recorder := &orderingRecorder{}

	storage := &missingOrderingStorage{recorder: recorder}

	repo := &orderingRepo{
		recorder: recorder,
		session: UploadSession{
			ID:            "session",
			AgentID:       "agent",
			State:         UploadStateUploading,
			ExpectedSize:  10,
			DurableOffset: 4,
			ExpiresAt:     time.Now().Add(time.Hour),
		},
	}

	a, err := backpressure.NewUploadAdmission(backpressure.UploadAdmissionConfig{
		MaxConcurrentUploads:  2,
		MaxConcurrentPerAgent: 1,
		MaxConcurrentStaging:  1,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	service, err := NewUploadChunkService(repo, a, newTestStagingQuota(t), storage, 4)
	if err != nil {
		t.Fatal(err)
	}

	_, err = service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    4,
			Data:      []byte("data"),
		},
	)

	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error = %v, want ErrStagingRecoveryRequired", err)
	}

	assertNoEvent(t, recorder, "advance-offset")
}

func assertNoEvent(t *testing.T, recorder *orderingRecorder, forbidden string) {
	t.Helper()

	for _, event := range recorder.snapshot() {
		if event == forbidden {
			t.Fatalf("unexpected event %q in %v", forbidden, recorder.snapshot())
		}
	}
}

func assertEventOrder(t *testing.T, events []string, expected ...string) {
	t.Helper()

	position := 0
	for _, event := range events {
		if position < len(expected) && event == expected[position] {
			position++
		}
	}

	if position != len(expected) {
		t.Fatalf("events = %v, expected ordered sequence %v", events, expected)
	}
}

func TestChunkService_UploadChunk_ConcurrentIdenticalRequestsRejectBusySession(t *testing.T) {
	service, repo, file, _ := newOrderingService(t, nil, 0, 10)
	file.writeEntered = make(chan struct{}, 1)
	file.releaseWrite = make(chan struct{})

	runRequest := func() error {
		_, err := service.UploadChunk(
			context.Background(),
			UploadChunkParams{
				AgentID:   "agent",
				SessionID: "session",
				Offset:    0,
				Data:      []byte("data"),
			},
		)
		return err
	}

	firstResult := make(chan error, 1)
	go func() { firstResult <- runRequest() }()
	select {
	case <-file.writeEntered:
	case <-time.After(time.Second):
		close(file.releaseWrite)
		t.Fatal("first request did not reach staging write")
	}

	secondResult := make(chan error, 1)
	go func() { secondResult <- runRequest() }()
	var secondErr error
	select {
	case secondErr = <-secondResult:
	case <-time.After(time.Second):
		close(file.releaseWrite)
		t.Fatal("concurrent request did not return while the session was busy")
	}

	close(file.releaseWrite)

	if !errors.Is(secondErr, backpressure.ErrUploadSessionBusy) {
		t.Fatalf("concurrent request error=%v, want session busy", secondErr)
	}

	if err := <-firstResult; err != nil {
		t.Fatalf("first UploadChunk: %v", err)
	}

	if repo.session.DurableOffset != 4 {
		t.Fatalf("DurableOffset = %d, want 4", repo.session.DurableOffset)
	}
}

func TestChunkService_UploadChunk_ConcurrentConflictingRequests(t *testing.T) {
	service, repo, _, _ := newOrderingService(t, nil, 0, 10)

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

			_, err := service.UploadChunk(
				context.Background(),
				UploadChunkParams{
					AgentID:   "agent",
					SessionID: "session",
					Offset:    0,
					Data:      payload,
				},
			)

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

	if repo.session.DurableOffset != 4 {
		t.Fatalf("DurableOffset = %d, want 4", repo.session.DurableOffset)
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
			service, repo, _, _ := newOrderingService(
				t,
				[]byte("abcdefgh"),
				8,
				16,
			)

			result, err := service.UploadChunk(
				context.Background(),
				UploadChunkParams{
					AgentID:   "agent",
					SessionID: "session",
					Offset:    tt.offset,
					Data:      []byte(tt.data),
				},
			)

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

			if repo.session.DurableOffset != tt.wantOffset {
				t.Fatalf(
					"DurableOffset = %d, want %d",
					repo.session.DurableOffset,
					tt.wantOffset,
				)
			}
		})
	}
}

func TestChunkService_UploadChunk_RetryEntireDurablePrefix(t *testing.T) {
	recorder := &orderingRecorder{}
	file := &orderingFile{
		recorder: recorder,
		data:     []byte("abcdefgh"),
	}
	storage := &orderingStorage{file: file, recorder: recorder}
	repo := &orderingRepo{
		recorder: recorder,
		session: UploadSession{
			ID:            "session",
			AgentID:       "agent",
			State:         UploadStateUploading,
			ExpectedSize:  16,
			DurableOffset: 8,
			ExpiresAt:     time.Now().Add(time.Hour),
		},
	}

	a, err := backpressure.NewUploadAdmission(backpressure.UploadAdmissionConfig{
		MaxConcurrentUploads:  2,
		MaxConcurrentPerAgent: 1,
		MaxConcurrentStaging:  1,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	service, err := NewUploadChunkService(repo, a, newTestStagingQuota(t), storage, 16)
	if err != nil {
		t.Fatal(err)
	}

	result, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    0,
			Data:      []byte("abcdefgh"),
		},
	)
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
	service, repo, file, recorder := newOrderingService(
		t,
		[]byte("abcdefghWXYZ"),
		8,
		16,
	)

	result, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    8,
			Data:      []byte("ijkl"),
		},
	)
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}

	if result.DurableOffset != 12 {
		t.Fatalf("DurableOffset = %d, want 12", result.DurableOffset)
	}

	if repo.session.DurableOffset != 12 {
		t.Fatalf(
			"repository offset = %d, want 12",
			repo.session.DurableOffset,
		)
	}

	if string(file.data) != "abcdefghijkl" {
		t.Fatalf("staging contents = %q, want %q",
			string(file.data), "abcdefghijkl")
	}

	assertEventOrder(
		t,
		recorder.snapshot(),
		"truncate",
		"write",
		"sync",
		"advance-offset",
	)
}

func TestChunkService_UploadChunk_StagingShorterThanDurableOffset(t *testing.T) {
	service, _, _, recorder := newOrderingService(
		t,
		[]byte("abcd"),
		8,
		16,
	)

	_, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    8,
			Data:      []byte("ijkl"),
		},
	)

	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf(
			"error = %v, want ErrStagingRecoveryRequired",
			err,
		)
	}

	assertNoEvent(t, recorder, "write")
	assertNoEvent(t, recorder, "advance-offset")
}

func TestChunkService_UploadChunk_ExactRetryDoesNotRewrite(t *testing.T) {
	service, repo, _, recorder := newOrderingService(
		t,
		[]byte("abcdefgh"),
		8,
		16,
	)

	result, err := service.UploadChunk(
		context.Background(),
		UploadChunkParams{
			AgentID:   "agent",
			SessionID: "session",
			Offset:    4,
			Data:      []byte("efgh"),
		},
	)
	if err != nil {
		t.Fatalf("UploadChunk: %v", err)
	}

	if !result.Duplicate {
		t.Fatal("expected duplicate=true")
	}

	if result.DurableOffset != 8 {
		t.Fatalf("DurableOffset = %d, want 8", result.DurableOffset)
	}

	assertNoEvent(t, recorder, "write")
	assertNoEvent(t, recorder, "sync")
	assertNoEvent(t, recorder, "truncate")
	assertNoEvent(t, recorder, "advance-offset")

	if repo.session.DurableOffset != 8 {
		t.Fatalf("repository offset = %d, want 8",
			repo.session.DurableOffset)
	}
}
