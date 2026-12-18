//go:build linux

package staging

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

func newTestFilesystem(t *testing.T) (*Filesystem, string) {
	t.Helper()

	root := filepath.Join(t.TempDir(), "staging")

	storage, err := NewFilesystem(root)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Errorf("close staging filesystem: %v", err)
		}
	})

	return storage, root
}

func newSessionID() string {
	return uuid.NewString()
}

func readAll(t *testing.T, file File) []byte {
	t.Helper()

	info, err := file.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	data := make([]byte, info.Size())

	if len(data) == 0 {
		return data
	}

	n, err := file.ReadAt(data, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt: %v", err)
	}

	return data[:n]
}

func TestNewFilesystem(t *testing.T) {
	root := filepath.Join(t.TempDir(), "nested", "staging")

	storage, err := NewFilesystem(root)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	defer storage.Close()

	info, err := os.Stat(root)
	if err != nil {
		t.Fatalf("stat root: %v", err)
	}

	if !info.IsDir() {
		t.Fatal("staging root is not a directory")
	}
}

func TestNewFilesystem_RejectsEmptyPath(t *testing.T) {
	_, err := NewFilesystem("")

	if err == nil {
		t.Fatal("expected error for empty path")
	}
}

func TestNewFilesystem_RejectsFinalSymlink(t *testing.T) {
	parent := t.TempDir()

	target := filepath.Join(parent, "target")
	link := filepath.Join(parent, "staging-link")

	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	_, err := NewFilesystem(link)

	if err == nil {
		t.Fatal("expected symlink rejection")
	}
}

func TestFilesystem_CreateAndOpen(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	file, err := storage.Create(sessionID)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := file.Close(); err != nil {
		t.Fatalf("close created file: %v", err)
	}

	opened, err := storage.Open(sessionID)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer opened.Close()

	info, err := opened.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	if !info.Mode().IsRegular() {
		t.Fatalf("expected regular file, got %v", info.Mode())
	}
}

func TestFilesystem_CreateDoesNotOverwrite(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	first, err := storage.Create(sessionID)
	if err != nil {
		t.Fatalf("first Create: %v", err)
	}
	defer first.Close()

	if _, err := first.WriteAt([]byte("original"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	_, err = storage.Create(sessionID)

	if !errors.Is(err, unix.EEXIST) {
		t.Fatalf("error = %v, want EEXIST", err)
	}

	opened, err := storage.Open(sessionID)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer opened.Close()

	got := string(readAll(t, opened))

	if got != "original" {
		t.Fatalf("contents = %q, want original", got)
	}
}

func TestFilesystem_WriteAndReadAt(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	file, err := storage.Create(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	first := []byte("hello")
	second := []byte("world")

	if n, err := file.WriteAt(first, 0); err != nil {
		t.Fatalf("first WriteAt: %v", err)
	} else if n != len(first) {
		t.Fatalf("first WriteAt wrote %d bytes, want %d", n, len(first))
	}

	if n, err := file.WriteAt(second, 5); err != nil {
		t.Fatalf("second WriteAt: %v", err)
	} else if n != len(second) {
		t.Fatalf("second WriteAt wrote %d bytes, want %d", n, len(second))
	}

	got := make([]byte, 10)

	if n, err := file.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	} else if n != len(got) {
		t.Fatalf("ReadAt returned %d bytes, want %d", n, len(got))
	}

	if string(got) != "helloworld" {
		t.Fatalf("contents = %q, want helloworld", got)
	}
}

func TestFilesystem_Sync(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	file, err := storage.Create(newSessionID())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	if _, err := file.WriteAt([]byte("durable"), 0); err != nil {
		t.Fatal(err)
	}

	if err := file.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func TestFilesystem_Truncate(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	file, err := storage.Create(newSessionID())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	if _, err := file.WriteAt([]byte("0123456789"), 0); err != nil {
		t.Fatal(err)
	}

	if err := file.Truncate(5); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}

	got := string(readAll(t, file))

	if got != "01234" {
		t.Fatalf("contents = %q, want 01234", got)
	}

	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}

	if info.Size() != 5 {
		t.Fatalf("size = %d, want 5", info.Size())
	}
}

func TestFilesystem_TruncateToZero(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	file, err := storage.Create(newSessionID())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	if _, err := file.WriteAt([]byte("payload"), 0); err != nil {
		t.Fatal(err)
	}

	if err := file.Truncate(0); err != nil {
		t.Fatal(err)
	}

	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}

	if info.Size() != 0 {
		t.Fatalf("size = %d, want 0", info.Size())
	}
}

func TestFilesystem_Remove(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	file, err := storage.Create(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	file.Close()

	if err := storage.Remove(sessionID); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	_, err = storage.Open(sessionID)

	if !errors.Is(err, ErrStagingFileMissing) {
		t.Fatalf("Open error = %v, want ENOENT", err)
	}
}

func TestFilesystem_RemoveMissingFile(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	// Removing a nonexistent file is intentionally idempotent.
	if err := storage.Remove(newSessionID()); err != nil {
		t.Fatalf("Remove missing file: %v", err)
	}
}

func TestFilesystem_InvalidSessionID(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	tests := []string{
		"",
		"not-a-uuid",
		"../../etc/passwd",
		"../outside",
		"/etc/passwd",
		"12345678",
		"550E8400-E29B-41D4-A716-446655440000",
	}

	for _, sessionID := range tests {
		t.Run(sessionID, func(t *testing.T) {
			if _, err := storage.Create(sessionID); !errors.Is(err, ErrInvalidSessionID) {
				t.Fatalf("Create error = %v, want ErrInvalidSessionID", err)
			}

			if _, err := storage.Open(sessionID); !errors.Is(err, ErrInvalidSessionID) {
				t.Fatalf("Open error = %v, want ErrInvalidSessionID", err)
			}

			if err := storage.Remove(sessionID); !errors.Is(err, ErrInvalidSessionID) {
				t.Fatalf("Remove error = %v, want ErrInvalidSessionID", err)
			}
		})
	}
}

func TestFilesystem_OpenRejectsSymlink(t *testing.T) {
	storage, root := newTestFilesystem(t)
	sessionID := newSessionID()

	target := filepath.Join(t.TempDir(), "target")

	if err := os.WriteFile(target, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(root, sessionID+stagingFileSuffix)

	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	_, err := storage.Open(sessionID)

	if err == nil {
		t.Fatal("expected symlink rejection")
	}

	if !errors.Is(err, unix.ELOOP) {
		t.Fatalf("error = %v, want ELOOP", err)
	}
}

func TestFilesystem_RemoveSymlinkDoesNotRemoveTarget(t *testing.T) {
	storage, root := newTestFilesystem(t)
	sessionID := newSessionID()

	target := filepath.Join(t.TempDir(), "target")

	if err := os.WriteFile(target, []byte("important"), 0600); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(root, sessionID+stagingFileSuffix)

	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	if err := storage.Remove(sessionID); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("target was removed: %v", err)
	}

	if string(got) != "important" {
		t.Fatalf("target contents = %q", got)
	}
}

func TestFilesystem_OpenRejectsFIFO(t *testing.T) {
	storage, root := newTestFilesystem(t)
	sessionID := newSessionID()

	path := filepath.Join(root, sessionID+stagingFileSuffix)

	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}

	_, err := storage.Open(sessionID)

	if !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("Open error = %v, want ErrNotRegularFile", err)
	}
}

func TestFilesystem_OpenRejectsDirectory(t *testing.T) {
	storage, root := newTestFilesystem(t)
	sessionID := newSessionID()

	path := filepath.Join(root, sessionID+stagingFileSuffix)

	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}

	_, err := storage.Open(sessionID)

	if err == nil {
		t.Fatal("expected directory rejection")
	}
}

func TestFilesystem_List(t *testing.T) {
	storage, root := newTestFilesystem(t)

	firstID := newSessionID()
	secondID := newSessionID()

	for _, id := range []string{firstID, secondID} {
		file, err := storage.Create(id)
		if err != nil {
			t.Fatal(err)
		}
		file.Close()
	}

	// An unrelated file must not be returned as an upload session.
	if err := os.WriteFile(
		filepath.Join(root, "unrelated.txt"),
		[]byte("ignore"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	entries, err := storage.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}

	found := map[string]bool{}

	for _, entry := range entries {
		found[entry.SessionID] = true
	}

	if !found[firstID] || !found[secondID] {
		t.Fatalf("missing expected session IDs: %+v", entries)
	}
}

func TestFilesystem_ListIgnoresInvalidSessionFilename(t *testing.T) {
	storage, root := newTestFilesystem(t)

	if err := os.WriteFile(
		filepath.Join(root, "not-a-uuid.part"),
		[]byte("ignore"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	entries, err := storage.List()
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 0 {
		t.Fatalf("entries = %+v, want empty", entries)
	}
}

func TestFilesystem_ListRejectsSymlinkSessionEntry(t *testing.T) {
	storage, root := newTestFilesystem(t)
	sessionID := newSessionID()

	target := filepath.Join(t.TempDir(), "target")

	if err := os.WriteFile(target, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(root, sessionID+stagingFileSuffix)

	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	_, err := storage.List()

	if !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("List error = %v, want ErrNotRegularFile", err)
	}
}

func TestFilesystem_Close(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	if err := storage.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := storage.Create(newSessionID()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Create error = %v, want ErrClosed", err)
	}

	if _, err := storage.Open(newSessionID()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open error = %v, want ErrClosed", err)
	}

	if _, err := storage.List(); !errors.Is(err, ErrClosed) {
		t.Fatalf("List error = %v, want ErrClosed", err)
	}

	if err := storage.Remove(newSessionID()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Remove error = %v, want ErrClosed", err)
	}
}

func TestFilesystem_TotalSize(t *testing.T) {
	root := t.TempDir()

	fs, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	files := map[string][]byte{
		"11111111-1111-4111-8111-111111111111": []byte("hello"),
		"22222222-2222-4222-8222-222222222222": []byte("world!"),
	}

	for id, data := range files {
		f, err := fs.Create(id)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := f.WriteAt(data, 0); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	total, err := fs.TotalSize()
	if err != nil {
		t.Fatal(err)
	}

	if total != 11 {
		t.Fatalf("expected 11 bytes, got %d", total)
	}
}

func TestFilesystem_TotalSize_RejectsSymlink(t *testing.T) {
	root := t.TempDir()

	fs, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	// stagingDir := filepath.Join(root, "staging")
	target := filepath.Join(root, "target")

	if err := os.WriteFile(target, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(root, "11111111-1111-4111-8111-111111111111.part")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	_, err = fs.TotalSize()
	if !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("expected ErrNotRegularFile, got %v", err)
	}
}

func TestFilesystem_TotalSize_Closed(t *testing.T) {
	root := t.TempDir()

	fs, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}

	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = fs.TotalSize()
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestFilesystem_CloseIsIdempotent(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}

	if err := storage.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestFilesystem_OpenFileRemainsUsableAfterStorageClose(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	file, err := storage.Create(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := file.WriteAt([]byte("still-open"), 0); err != nil {
		t.Fatalf("WriteAt after storage Close: %v", err)
	}

	if err := file.Sync(); err != nil {
		t.Fatalf("Sync after storage Close: %v", err)
	}
}

func TestFilesystem_ConcurrentCreateSameSession(t *testing.T) {
	storage, _ := newTestFilesystem(t)
	sessionID := newSessionID()

	const workers = 16

	var wg sync.WaitGroup
	var successes atomic.Int32
	var conflicts atomic.Int32

	wg.Add(workers)

	for range workers {
		go func() {
			defer wg.Done()

			file, err := storage.Create(sessionID)

			switch {
			case err == nil:
				successes.Add(1)
				_ = file.Close()

			case errors.Is(err, unix.EEXIST):
				conflicts.Add(1)

			default:
				t.Errorf("unexpected Create error: %v", err)
			}
		}()
	}

	wg.Wait()

	if got := successes.Load(); got != 1 {
		t.Fatalf("successful creates = %d, want 1", got)
	}

	if got := conflicts.Load(); got != workers-1 {
		t.Fatalf("create conflicts = %d, want %d", got, workers-1)
	}
}

func TestFilesystem_ConcurrentCreateDifferentSessions(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	const workers = 16

	var wg sync.WaitGroup
	wg.Add(workers)

	for range workers {
		go func() {
			defer wg.Done()

			file, err := storage.Create(newSessionID())
			if err != nil {
				t.Errorf("Create: %v", err)
				return
			}

			if err := file.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}

	wg.Wait()
}

func TestFilesystem_StorageCloseConcurrentWithCreate(t *testing.T) {
	storage, _ := newTestFilesystem(t)

	const workers = 16

	var wg sync.WaitGroup
	wg.Add(workers)

	for range workers {
		go func() {
			defer wg.Done()

			file, err := storage.Create(newSessionID())
			if err != nil {
				if errors.Is(err, ErrClosed) {
					return
				}

				t.Errorf("Create: %v", err)
				return
			}

			if err := file.Close(); err != nil {
				t.Errorf("file Close: %v", err)
			}
		}()
	}

	// Closing races with Create. Both operations are serialized by
	// Filesystem.mu, so no descriptor can be used after it is closed.
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}

	wg.Wait()
}

func TestValidateSessionID(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		wantErr bool
	}{
		{
			name: "valid UUID",
			id:   "11111111-1111-4111-8111-111111111111",
		},
		{
			name:    "empty",
			id:      "",
			wantErr: true,
		},
		{
			name:    "too short",
			id:      "11111111-1111-4111-8111",
			wantErr: true,
		},
		{
			name:    "missing hyphen",
			id:      "11111111111141118111111111111111",
			wantErr: true,
		},
		{
			name:    "uppercase",
			id:      "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA",
			wantErr: true,
		},
		{
			name:    "path traversal",
			id:      "../etc/passwd",
			wantErr: true,
		},
		{
			name:    "invalid hex",
			id:      "zzzzzzzz-zzzz-4zzz-8zzz-zzzzzzzzzzzz",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSessionID(tt.id)

			if tt.wantErr && err == nil {
				t.Fatal("expected validation error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}


func TestFilesystem_TotalSizeDoesNotCloseDescriptorsItDoesNotOwn(t *testing.T) {
	storage, err := NewFilesystem(filepath.Join(t.TempDir(), "staging"))
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	t.Cleanup(func() { _ = storage.Close() })

	for range 20 {
		if _, err := storage.TotalSize(); err != nil {
			t.Fatalf("TotalSize: %v", err)
		}
	}

	// The next descriptor opened reuses a number TotalSize used to hold.
	f, err := storage.Create(uuid.NewString())
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })

	// Run any finalizers TotalSize left behind.
	for range 5 {
		runtime.GC()
		time.Sleep(20 * time.Millisecond)
	}

	if _, err := f.WriteAt([]byte("still open"), 0); err != nil {
		t.Fatalf("descriptor was closed behind our back: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}
}

func TestFilesystem_TotalSizeIsRepeatable(t *testing.T) {
	storage, err := NewFilesystem(filepath.Join(t.TempDir(), "staging"))
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	t.Cleanup(func() { _ = storage.Close() })

	f, err := storage.Create(uuid.NewString())
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.WriteAt(make([]byte, 100), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = f.Close()

	for i := range 3 {
		if got, err := storage.TotalSize(); err != nil || got != 100 {
			t.Fatalf("TotalSize call %d = %d, %v; want 100", i+1, got, err)
		}
	}
}
