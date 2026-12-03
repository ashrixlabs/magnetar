package staging

import (
	"errors"
	"os"
)

var (
	ErrInvalidSessionID   = errors.New("invalid upload session ID")
	ErrClosed             = errors.New("staging storage is closed")
	ErrNotRegularFile     = errors.New("staging entry is not a regular file")
	ErrStagingFileMissing = errors.New("staging file missing")
)

type File interface {
	ReadAt(p []byte, off int64) (int, error)
	WriteAt(p []byte, off int64) (int, error)
	Sync() error
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
	Close() error
}

type Entry struct {
	SessionID string
}

type Storage interface {
	Create(sessionID string) (File, error)
	Open(sessionID string) (File, error)
	Remove(sessionID string) error
	Close() error
	TotalSize() (int64, error)
}

type RecoveryStorage interface {
	Storage
	List() ([]Entry, error)
}
