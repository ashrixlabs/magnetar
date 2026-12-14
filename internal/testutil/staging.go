package testutil

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

// Staging owns an isolated on-disk staging directory backed by the real
// staging.Filesystem implementation.
type Staging struct {
	Root string
	FS   *staging.Filesystem
}

// NewStaging creates a temporary directory, initializes staging.Filesystem on it,
// and registers cleanup.
func NewStaging(t testing.TB) *Staging {
	t.Helper()

	s := &Staging{
		Root: t.TempDir(),
	}

	s.open(t)

	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("close test staging filesystem: %v", err)
		}
	})

	return s
}

// Reopen closes the current staging handle and reopens the same directory.
func (s *Staging) Reopen(t testing.TB) {
	t.Helper()

	if s == nil {
		t.Fatal("Staging test fixture is nil")
	}

	if err := s.Close(); err != nil {
		t.Fatalf("close staging before reopen: %v", err)
	}

	s.open(t)
}

// Close closes the underlying staging filesystem. It is safe to call repeatedly.
func (s *Staging) Close() error {
	if s == nil || s.FS == nil {
		return nil
	}

	err := s.FS.Close()
	s.FS = nil
	return err
}

func (s *Staging) open(t testing.TB) {
	t.Helper()

	fs, err := staging.NewFilesystem(s.Root)
	if err != nil {
		t.Fatalf("open test staging filesystem: %v", err)
	}

	s.FS = fs
}

// Decorator wraps the real staging filesystem in a StagingDecorator for
// per-method error injection.
func (s *Staging) Decorator() *StagingDecorator {
	return &StagingDecorator{
		RecoveryStorage: s.FS,
	}
}

// RawPath returns the on-disk path of the staging file for sessionID.
func (s *Staging) RawPath(sessionID string) string {
	return filepath.Join(s.Root, sessionID+".part")
}

// WriteRawFile writes data directly to the staging directory on disk, bypassing
// staging.Filesystem checks so tests can simulate partial tails, corruption, or
// orphan files.
func (s *Staging) WriteRawFile(t testing.TB, sessionID string, data []byte) {
	t.Helper()

	if err := os.WriteFile(s.RawPath(sessionID), data, 0600); err != nil {
		t.Fatalf("write raw staging file %s: %v", sessionID, err)
	}
}

// ReadRawFile reads raw bytes from the staging file on disk.
func (s *Staging) ReadRawFile(t testing.TB, sessionID string) []byte {
	t.Helper()

	data, err := os.ReadFile(s.RawPath(sessionID))
	if err != nil {
		t.Fatalf("read raw staging file %s: %v", sessionID, err)
	}
	return data
}

// StagingDecorator wraps a staging.RecoveryStorage (which also satisfies
// staging.Storage) and allows overriding individual methods to inject failures.
type StagingDecorator struct {
	staging.RecoveryStorage

	CreateFn    func(sessionID string) (staging.File, error)
	OpenFn      func(sessionID string) (staging.File, error)
	RemoveFn    func(sessionID string) error
	CloseFn     func() error
	TotalSizeFn func() (int64, error)
	ListFn      func() ([]staging.Entry, error)
}

func (d *StagingDecorator) Create(sessionID string) (staging.File, error) {
	if d.CreateFn != nil {
		return d.CreateFn(sessionID)
	}
	return d.RecoveryStorage.Create(sessionID)
}

func (d *StagingDecorator) Open(sessionID string) (staging.File, error) {
	if d.OpenFn != nil {
		return d.OpenFn(sessionID)
	}
	return d.RecoveryStorage.Open(sessionID)
}

func (d *StagingDecorator) Remove(sessionID string) error {
	if d.RemoveFn != nil {
		return d.RemoveFn(sessionID)
	}
	return d.RecoveryStorage.Remove(sessionID)
}

func (d *StagingDecorator) Close() error {
	if d.CloseFn != nil {
		return d.CloseFn()
	}
	return d.RecoveryStorage.Close()
}

func (d *StagingDecorator) TotalSize() (int64, error) {
	if d.TotalSizeFn != nil {
		return d.TotalSizeFn()
	}
	return d.RecoveryStorage.TotalSize()
}

func (d *StagingDecorator) List() ([]staging.Entry, error) {
	if d.ListFn != nil {
		return d.ListFn()
	}
	return d.RecoveryStorage.List()
}

// StagingFileDecorator wraps a real staging.File and allows overriding
// individual file I/O operations (e.g. WriteAt, Sync, Truncate) to inject
// durability-boundary errors.
type StagingFileDecorator struct {
	staging.File

	ReadAtFn   func(p []byte, off int64) (int, error)
	WriteAtFn  func(p []byte, off int64) (int, error)
	SyncFn     func() error
	TruncateFn func(size int64) error
	StatFn     func() (os.FileInfo, error)
	CloseFn    func() error
}

func (f *StagingFileDecorator) ReadAt(p []byte, off int64) (int, error) {
	if f.ReadAtFn != nil {
		return f.ReadAtFn(p, off)
	}
	return f.File.ReadAt(p, off)
}

func (f *StagingFileDecorator) WriteAt(p []byte, off int64) (int, error) {
	if f.WriteAtFn != nil {
		return f.WriteAtFn(p, off)
	}
	return f.File.WriteAt(p, off)
}

func (f *StagingFileDecorator) Sync() error {
	if f.SyncFn != nil {
		return f.SyncFn()
	}
	return f.File.Sync()
}

func (f *StagingFileDecorator) Truncate(size int64) error {
	if f.TruncateFn != nil {
		return f.TruncateFn(size)
	}
	return f.File.Truncate(size)
}

func (f *StagingFileDecorator) Stat() (os.FileInfo, error) {
	if f.StatFn != nil {
		return f.StatFn()
	}
	return f.File.Stat()
}

func (f *StagingFileDecorator) Close() error {
	if f.CloseFn != nil {
		return f.CloseFn()
	}
	return f.File.Close()
}

var (
	_ staging.Storage         = (*StagingDecorator)(nil)
	_ staging.RecoveryStorage = (*StagingDecorator)(nil)
	_ staging.File            = (*StagingFileDecorator)(nil)
)
