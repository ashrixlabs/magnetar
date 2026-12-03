//go:build linux

package staging

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

const stagingFileSuffix = ".part"

type Filesystem struct {
	mu sync.Mutex

	dirFD  int
	closed bool
}

type filesystemFile struct {
	file *os.File
}

// NewFilesystem opens or creates the dedicated staging directory.
//
// The configured directory is operator-controlled. Its parent path must
// not be writable by untrusted users. The final directory component is
// opened with O_NOFOLLOW to reject a symlink at that location.
func NewFilesystem(root string) (*Filesystem, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("staging directory is required")
	}

	root = filepath.Clean(root)

	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, fmt.Errorf("create staging directory: %w", err)
	}

	fd, err := unix.Open(
		root,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open staging directory: %w", err)
	}

	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("stat staging directory: %w", err)
	}

	if stat.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(fd)
		return nil, errors.New("staging path is not a directory")
	}

	// Persist directory metadata before accepting uploads.
	if err := unix.Fsync(fd); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("sync staging directory: %w", err)
	}

	return &Filesystem{dirFD: fd}, nil
}

func (s *Filesystem) Create(sessionID string) (File, error) {
	name, err := stagingFilename(sessionID)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrClosed
	}

	fd, err := unix.Openat(
		s.dirFD,
		name,
		unix.O_RDWR|
			unix.O_CREAT|
			unix.O_EXCL|
			unix.O_CLOEXEC|
			unix.O_NOFOLLOW|
			unix.O_NONBLOCK,
		0600,
	)
	if err != nil {
		return nil, fmt.Errorf("create staging file: %w", err)
	}

	file := os.NewFile(uintptr(fd), name)

	// The file's directory entry must be durable before the caller can
	// acknowledge any data written to this newly created file.
	if err := unix.Fsync(s.dirFD); err != nil {
		_ = file.Close()
		_ = unix.Unlinkat(s.dirFD, name, 0)
		_ = unix.Fsync(s.dirFD)

		return nil, fmt.Errorf("sync staging directory after create: %w", err)
	}

	return &filesystemFile{file: file}, nil
}

func (s *Filesystem) Open(sessionID string) (File, error) {
	name, err := stagingFilename(sessionID)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrClosed
	}

	// O_NONBLOCK prevents a malicious FIFO from blocking the server
	// before we have an opportunity to inspect its file type.
	fd, err := unix.Openat(
		s.dirFD,
		name,
		unix.O_RDWR|
			unix.O_CLOEXEC|
			unix.O_NOFOLLOW|
			unix.O_NONBLOCK,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open staging file: %w", err)
	}

	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("stat staging file: %w", err)
	}

	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, ErrNotRegularFile
	}

	return &filesystemFile{
		file: os.NewFile(uintptr(fd), name),
	}, nil
}

func (s *Filesystem) Remove(sessionID string) error {
	name, err := stagingFilename(sessionID)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}

	err = unix.Unlinkat(s.dirFD, name, 0)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("remove staging file: %w", err)
	}

	// Removing a file is not durable until its directory entry is synced.
	if err := unix.Fsync(s.dirFD); err != nil {
		return fmt.Errorf("sync staging directory after remove: %w", err)
	}

	return nil
}

func (s *Filesystem) List() ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrClosed
	}

	// Open "." relative to dirFD instead of dup: dup would share the
	// directory file offset with the original descriptor.
	fd, err := unix.Openat(
		s.dirFD,
		".",
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open staging directory for listing: %w", err)
	}

	dir := os.NewFile(uintptr(fd), "staging")
	defer dir.Close()

	dirEntries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, fmt.Errorf("read staging directory: %w", err)
	}

	entries := make([]Entry, 0, len(dirEntries))

	for _, item := range dirEntries {
		name := item.Name()

		if !strings.HasSuffix(name, stagingFileSuffix) {
			continue
		}

		sessionID := strings.TrimSuffix(name, stagingFileSuffix)

		if _, err := stagingFilename(sessionID); err != nil {
			// Unknown names are not treated as upload sessions. Recovery
			// must never derive a session ID from an arbitrary filename.
			continue
		}

		var stat unix.Stat_t
		if err := unix.Fstatat(
			s.dirFD,
			name,
			&stat,
			unix.AT_SYMLINK_NOFOLLOW,
		); err != nil {
			return nil, fmt.Errorf("stat staging entry %q: %w", name, err)
		}

		if stat.Mode&unix.S_IFMT != unix.S_IFREG {
			return nil, fmt.Errorf(
				"staging entry %q: %w",
				name,
				ErrNotRegularFile,
			)
		}

		entries = append(entries, Entry{SessionID: sessionID})
	}

	return entries, nil
}

func (s *Filesystem) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true

	err := unix.Close(s.dirFD)
	s.dirFD = -1

	if err != nil {
		return fmt.Errorf("close staging directory: %w", err)
	}

	return nil
}

func stagingFilename(sessionID string) (string, error) {
	id, err := uuid.Parse(sessionID)
	if err != nil || id.String() != sessionID {
		return "", ErrInvalidSessionID
	}

	return sessionID + stagingFileSuffix, nil
}

func (f *filesystemFile) ReadAt(p []byte, off int64) (int, error) {
	return f.file.ReadAt(p, off)
}

func (f *filesystemFile) WriteAt(p []byte, off int64) (int, error) {
	return f.file.WriteAt(p, off)
}

func (f *filesystemFile) Sync() error {
	return f.file.Sync()
}

func (f *filesystemFile) Truncate(size int64) error {
	return f.file.Truncate(size)
}

func (f *filesystemFile) Stat() (os.FileInfo, error) {
	return f.file.Stat()
}

func (f *filesystemFile) Close() error {
	return f.file.Close()
}
