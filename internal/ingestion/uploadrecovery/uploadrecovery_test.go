package uploadrecovery

import (
	"context"
	"errors"
	"io"
	"os"

	// "path/filepath"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

const (
	recoverySessionA = "11111111-1111-4111-8111-111111111111"
	recoverySessionB = "22222222-2222-4222-8222-222222222222"
	recoverySessionC = "33333333-3333-4333-8333-333333333333"
)

type recoveryFileInfo struct {
	name string
	size int64
	mode os.FileMode
}

func (i recoveryFileInfo) Name() string       { return i.name }
func (i recoveryFileInfo) Size() int64        { return i.size }
func (i recoveryFileInfo) Mode() os.FileMode  { return i.mode }
func (i recoveryFileInfo) ModTime() time.Time { return time.Time{} }
func (i recoveryFileInfo) IsDir() bool        { return i.mode.IsDir() }
func (i recoveryFileInfo) Sys() any           { return nil }

type recoveryTestFile struct {
	data        []byte
	truncateErr error
	syncErr     error
	statErr     error
	closeErr    error
	closed      bool
}

func (f *recoveryTestFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}

	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *recoveryTestFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}

	end := off + int64(len(p))
	if end > int64(len(f.data)) {
		f.data = append(f.data, make([]byte, end-int64(len(f.data)))...)
	}
	copy(f.data[off:end], p)
	return len(p), nil
}

func (f *recoveryTestFile) Sync() error {
	return f.syncErr
}

func (f *recoveryTestFile) Truncate(size int64) error {
	if f.truncateErr != nil {
		return f.truncateErr
	}
	if size < 0 {
		return errors.New("negative truncate size")
	}

	if size <= int64(len(f.data)) {
		f.data = f.data[:size]
		return nil
	}

	f.data = append(f.data, make([]byte, size-int64(len(f.data)))...)
	return nil
}

func (f *recoveryTestFile) Stat() (os.FileInfo, error) {
	if f.statErr != nil {
		return nil, f.statErr
	}

	return recoveryFileInfo{
		name: "staging-file",
		size: int64(len(f.data)),
		mode: 0600,
	}, nil
}

func (f *recoveryTestFile) Close() error {
	f.closed = true
	return f.closeErr
}

type recoveryTestStorage struct {
	files     map[string]*recoveryTestFile
	listErr   error
	removeErr error
	totalErr  error
}

func newRecoveryTestStorage() *recoveryTestStorage {
	return &recoveryTestStorage{
		files: make(map[string]*recoveryTestFile),
	}
}

func (s *recoveryTestStorage) Create(id string) (staging.File, error) {
	if _, exists := s.files[id]; exists {
		return nil, os.ErrExist
	}

	file := &recoveryTestFile{}
	s.files[id] = file
	return file, nil
}

func (s *recoveryTestStorage) Open(id string) (staging.File, error) {
	file, exists := s.files[id]
	if !exists {
		return nil, staging.ErrStagingFileMissing
	}
	return file, nil
}

func (s *recoveryTestStorage) Remove(id string) error {
	if s.removeErr != nil {
		return s.removeErr
	}
	delete(s.files, id)
	return nil
}

func (s *recoveryTestStorage) Close() error {
	return nil
}

func (s *recoveryTestStorage) List() ([]staging.Entry, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}

	entries := make([]staging.Entry, 0, len(s.files))
	for id := range s.files {
		entries = append(entries, staging.Entry{SessionID: id})
	}
	return entries, nil
}

func (s *recoveryTestStorage) TotalSize() (int64, error) {
	if s.totalErr != nil {
		return 0, s.totalErr
	}

	var total int64
	for _, file := range s.files {
		total += int64(len(file.data))
	}
	return total, nil
}

type recoveryTestRepo struct {
	sessions []ingestion.RecoverableUpload
	listErr  error
	resetErr error
	resets   []string
}

func (r *recoveryTestRepo) ListForRecovery(
	ctx context.Context,
) ([]ingestion.RecoverableUpload, error) {
	if r.listErr != nil {
		return nil, r.listErr
	}

	out := make([]ingestion.RecoverableUpload, len(r.sessions))
	copy(out, r.sessions)
	return out, nil
}

func (r *recoveryTestRepo) ResetOffsetForRecovery(
	ctx context.Context,
	sessionID string,
	expectedOffset int64,
	now time.Time,
) error {
	if r.resetErr != nil {
		return r.resetErr
	}

	for i := range r.sessions {
		session := &r.sessions[i]
		if session.ID != sessionID {
			continue
		}

		if session.State != ingestion.UploadStateUploading {
			return ingestion.ErrUploadSessionNotActive
		}
		if session.DurableOffset != expectedOffset {
			if session.DurableOffset == 0 {
				return nil
			}
			return ingestion.ErrUploadOffsetConflict
		}

		session.DurableOffset = 0
		r.resets = append(r.resets, sessionID)
		return nil
	}

	return ingestion.ErrUploadSessionNotFound
}

func newRecoverySession(
	id string,
	state ingestion.UploadState,
	offset int64,
	expectedSize int64,
) ingestion.RecoverableUpload {
	return ingestion.RecoverableUpload{
		ID:            id,
		AgentID:       "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		State:         state,
		DurableOffset: offset,
		ExpectedSize:  expectedSize,
		ExpiresAt:     time.Now().Add(time.Hour),
		StagingKey:    "staging/" + id,
	}
}

func TestUploadRecovery_MissingFileWithZeroOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(
				recoverySessionA,
				ingestion.UploadStateUploading,
				0,
				100,
			),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.ResetOffsets != 0 {
		t.Fatalf("expected no reset, got %d", result.ResetOffsets)
	}
	if len(repo.resets) != 0 {
		t.Fatalf("unexpected resets: %v", repo.resets)
	}
}

func TestUploadRecovery_MissingFileWithNonZeroOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(
				recoverySessionA,
				ingestion.UploadStateUploading,
				64,
				100,
			),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.ResetOffsets != 1 {
		t.Fatalf("expected one reset, got %d", result.ResetOffsets)
	}
	if len(repo.resets) != 1 || repo.resets[0] != recoverySessionA {
		t.Fatalf("unexpected reset calls: %v", repo.resets)
	}
}

func TestUploadRecovery_FileMatchesDurableOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{
		data: []byte("12345678"),
	}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(
				recoverySessionA,
				ingestion.UploadStateUploading,
				8,
				100,
			),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.RecoveredSessions != 0 {
		t.Fatalf("expected no recovery changes, got %d", result.RecoveredSessions)
	}
	if len(repo.resets) != 0 {
		t.Fatalf("unexpected resets: %v", repo.resets)
	}
}

func TestUploadRecovery_TruncatesUncommittedTail(t *testing.T) {
	storage := newRecoveryTestStorage()
	file := &recoveryTestFile{
		data: []byte("committed-tail"),
	}
	storage.files[recoverySessionA] = file

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(
				recoverySessionA,
				ingestion.UploadStateUploading,
				9,
				100,
			),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if string(file.data) != "committed" {
		t.Fatalf("expected committed prefix, got %q", file.data)
	}
	if result.TruncatedFiles != 1 {
		t.Fatalf("expected one truncated file, got %d", result.TruncatedFiles)
	}
	if len(repo.resets) != 0 {
		t.Fatalf("truncating an uncommitted tail must not reset the DB offset")
	}
}

func TestUploadRecovery_ShortFileClearsAndResetsOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	file := &recoveryTestFile{
		data: []byte("short"),
	}
	storage.files[recoverySessionA] = file

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(
				recoverySessionA,
				ingestion.UploadStateUploading,
				8,
				100,
			),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(file.data) != 0 {
		t.Fatalf("expected file to be cleared, got %q", file.data)
	}
	if result.ResetOffsets != 1 {
		t.Fatalf("expected one offset reset, got %d", result.ResetOffsets)
	}
}

func TestUploadRecovery_RejectsInvalidOffsets(t *testing.T) {
	tests := []struct {
		name   string
		offset int64
		size   int64
	}{
		{name: "negative offset", offset: -1, size: 100},
		{name: "negative expected size", offset: 0, size: -1},
		{name: "offset exceeds expected size", offset: 101, size: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storage := newRecoveryTestStorage()
			repo := &recoveryTestRepo{
				sessions: []ingestion.RecoverableUpload{
					newRecoverySession(
						recoverySessionA,
						ingestion.UploadStateUploading,
						tt.offset,
						tt.size,
					),
				},
			}

			_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
			if err == nil {
				t.Fatal("expected recovery error")
			}
			if len(repo.resets) != 0 {
				t.Fatalf("invalid offsets must not trigger reset: %v", repo.resets)
			}
		})
	}
}

func TestUploadRecovery_RejectsDuplicateSessionIDs(t *testing.T) {
	storage := newRecoveryTestStorage()
	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 0, 10),
			newRecoverySession(recoverySessionA, ingestion.UploadStateStaged, 0, 10),
		},
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected duplicate session ID error")
	}
}

func TestUploadRecovery_RemovesOrphanFiles(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{data: []byte("known")}
	storage.files[recoverySessionB] = &recoveryTestFile{data: []byte("orphan")}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 5, 10),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.RemovedOrphans != 1 {
		t.Fatalf("expected one orphan removal, got %d", result.RemovedOrphans)
	}
	if _, exists := storage.files[recoverySessionB]; exists {
		t.Fatal("orphan file still exists")
	}
}

func TestUploadRecovery_DoesNotRemoveFilesForStagedOrTerminalSessions(t *testing.T) {
	states := []ingestion.UploadState{
		ingestion.UploadStateStaged,
		ingestion.UploadStateCommitted,
		ingestion.UploadStateExpired,
		ingestion.UploadStateSuperseded,
		ingestion.UploadStateRejected,
	}

	storage := newRecoveryTestStorage()
	sessions := make([]ingestion.RecoverableUpload, 0, len(states))

	ids := []string{
		recoverySessionA,
		recoverySessionB,
		recoverySessionC,
		"44444444-4444-4444-8444-444444444444",
		"55555555-5555-4555-8555-555555555555",
	}

	for i, state := range states {
		id := ids[i]
		sessions = append(sessions, newRecoverySession(id, state, 0, 10))
		storage.files[id] = &recoveryTestFile{data: []byte("retain")}
	}

	repo := &recoveryTestRepo{sessions: sessions}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.RemovedOrphans != 0 {
		t.Fatalf("expected no removals, got %d", result.RemovedOrphans)
	}
	if len(storage.files) != len(states) {
		t.Fatalf("expected %d retained files, got %d", len(states), len(storage.files))
	}
	if len(result.StagedSessions) != 1 {
		t.Fatalf("expected one staged session, got %d", len(result.StagedSessions))
	}
}

func TestUploadRecovery_DatabaseListFailureDoesNotTouchStaging(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{data: []byte("keep")}

	repo := &recoveryTestRepo{
		listErr: errors.New("database unavailable"),
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}

	if _, exists := storage.files[recoverySessionA]; !exists {
		t.Fatal("staging file was removed despite database list failure")
	}
}

func TestUploadRecovery_StagingListFailure(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.listErr = errors.New("filesystem unavailable")

	repo := &recoveryTestRepo{}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestUploadRecovery_TruncateFailureDoesNotResetOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{
		data:        []byte("short"),
		truncateErr: errors.New("disk error"),
	}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 8, 100),
		},
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected truncate error")
	}
	if len(repo.resets) != 0 {
		t.Fatal("database offset was reset after truncate failure")
	}
}

func TestUploadRecovery_SyncFailureDoesNotResetOffset(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{
		data:    []byte("short"),
		syncErr: errors.New("disk sync failure"),
	}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 8, 100),
		},
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected sync error")
	}
	if len(repo.resets) != 0 {
		t.Fatal("database offset was reset after sync failure")
	}
}

func TestUploadRecovery_DatabaseResetFailure(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{
		data: []byte("short"),
	}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 8, 100),
		},
		resetErr: errors.New("database unavailable"),
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected database reset error")
	}
}

func TestUploadRecovery_CalculatesActualStagingBytes(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{data: []byte("12345")}
	storage.files[recoverySessionB] = &recoveryTestFile{data: []byte("123")}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 5, 10),
			newRecoverySession(recoverySessionB, ingestion.UploadStateStaged, 3, 10),
		},
	}

	result, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.TotalStagingBytes != 8 {
		t.Fatalf("expected 8 staging bytes, got %d", result.TotalStagingBytes)
	}
}

func TestUploadRecovery_CanceledContext(t *testing.T) {
	storage := newRecoveryTestStorage()
	repo := &recoveryTestRepo{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := NewUploadRecovery(repo, storage).Recover(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestUploadRecovery_OrphanRemovalFailure(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionB] = &recoveryTestFile{data: []byte("orphan")}
	storage.removeErr = errors.New("permission denied")

	repo := &recoveryTestRepo{}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected orphan removal error")
	}
}

func TestUploadRecovery_TotalSizeFailure(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.totalErr = errors.New("stat failure")

	repo := &recoveryTestRepo{}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected total size error")
	}
}

func TestUploadRecovery_StagingStatFailure(t *testing.T) {
	storage := newRecoveryTestStorage()
	storage.files[recoverySessionA] = &recoveryTestFile{
		data:    []byte("123"),
		statErr: errors.New("stat failure"),
	}

	repo := &recoveryTestRepo{
		sessions: []ingestion.RecoverableUpload{
			newRecoverySession(recoverySessionA, ingestion.UploadStateUploading, 3, 10),
		},
	}

	_, err := NewUploadRecovery(repo, storage).Recover(context.Background())
	if err == nil {
		t.Fatal("expected stat error")
	}
}
