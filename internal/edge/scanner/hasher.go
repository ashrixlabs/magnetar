package scanner

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"golang.org/x/sys/unix"
)

const hashBufferSize = 128 * 1024 // 128 KiB

// HashFile securely opens and hashes a file relative to an already-open
// source-root directory.
//
// The caller owns rootFD. HashFile owns and closes the file descriptor
// returned by openat2.
//
// It returns an observation suitable for state.Store.ObserveFile.
func HashFile(
	ctx context.Context,
	rootFD int,
	sourceID string,
	relativePath string,
	maxFileSize int64,
) (state.File, error) {
	if ctx == nil {
		return state.File{}, errors.New("context is required")
	}

	if err := ctx.Err(); err != nil {
		return state.File{}, err
	}

	if rootFD < 0 {
		return state.File{}, errors.New("invalid source root descriptor")
	}

	if strings.TrimSpace(sourceID) == "" {
		return state.File{}, errors.New("source ID is required")
	}

	if maxFileSize <= 0 {
		return state.File{}, errors.New("maximum file size must be positive")
	}

	if err := validateRelativePath(relativePath); err != nil {
		return state.File{}, err
	}

	fd, err := unix.Openat2(rootFD, relativePath, &unix.OpenHow{
		Flags: unix.O_RDONLY |
			unix.O_CLOEXEC |
			unix.O_NOFOLLOW |
			unix.O_NONBLOCK,

		Resolve: unix.RESOLVE_BENEATH |
			unix.RESOLVE_NO_SYMLINKS |
			unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return state.File{}, fmt.Errorf(
			"securely open source file %q: %w",
			relativePath,
			err,
		)
	}
	defer unix.Close(fd)

	var before unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil {
		return state.File{}, fmt.Errorf(
			"stat source file %q before hashing: %w",
			relativePath,
			err,
		)
	}

	if before.Mode&unix.S_IFMT != unix.S_IFREG {
		return state.File{}, fmt.Errorf(
			"source file %q is not a regular file",
			relativePath,
		)
	}

	if before.Size < 0 {
		return state.File{}, fmt.Errorf(
			"source file %q has an invalid size",
			relativePath,
		)
	}

	if before.Size > maxFileSize {
		return state.File{}, fmt.Errorf(
			"source file %q exceeds maximum size: %d > %d bytes",
			relativePath,
			before.Size,
			maxFileSize,
		)
	}

	digest, bytesRead, err := hashDescriptor(ctx, fd)
	if err != nil {
		return state.File{}, fmt.Errorf(
			"hash source file %q: %w",
			relativePath,
			err,
		)
	}

	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return state.File{}, fmt.Errorf(
			"stat source file %q after hashing: %w",
			relativePath,
			err,
		)
	}

	if !sameFileSnapshot(&before, &after) {
		return state.File{}, fmt.Errorf(
			"source file %q changed during hashing",
			relativePath,
		)
	}

	if bytesRead != before.Size {
		return state.File{}, fmt.Errorf(
			"source file %q changed during hashing: read %d bytes, expected %d",
			relativePath,
			bytesRead,
			before.Size,
		)
	}

	if err := ctx.Err(); err != nil {
		return state.File{}, err
	}

	return state.File{
		SourceID:     sourceID,
		RelativePath: relativePath,
		Size:         before.Size,
		MtimeNS:      timestampNS(before.Mtim),
		CtimeNS:      timestampNS(before.Ctim),
		SHA256:       digest,
	}, nil
}

func hashDescriptor(ctx context.Context,fd int) ([]byte, int64, error) {
	h := sha256.New()

	buf := make([]byte, hashBufferSize)

	var total int64

	for {
		if err := ctx.Err(); err != nil {
			return nil, total, err
		}

		n, err := unix.Read(fd, buf)

		if n > 0 {
			if _, writeErr := h.Write(buf[:n]); writeErr != nil {
				return nil, total, writeErr
			}

			total += int64(n)
		}

		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}

			return nil, total, err
		}

		if n == 0 {
			break
		}
	}

	return h.Sum(nil), total, nil
}

func validateRelativePath(relativePath string) error {
	if relativePath == "" {
		return errors.New("relative path is required")
	}

	if strings.ContainsRune(relativePath, '\x00') {
		return errors.New("relative path contains a NUL byte")
	}

	if path.IsAbs(relativePath) {
		return errors.New("absolute paths are not allowed")
	}

	if path.Clean(relativePath) != relativePath {
		return fmt.Errorf("relative path %q is not clean", relativePath)
	}

	if relativePath == "." ||
		relativePath == ".." ||
		strings.HasPrefix(relativePath, "../") {
		return fmt.Errorf("relative path %q escapes source root", relativePath)
	}

	return nil
}

func sameFileSnapshot(before, after *unix.Stat_t) bool {
	return before.Dev == after.Dev &&
		before.Ino == after.Ino &&
		before.Size == after.Size &&
		before.Mtim == after.Mtim &&
		before.Ctim == after.Ctim
}

func timestampNS(ts unix.Timespec) int64 {
	return ts.Sec*1e9 + ts.Nsec
}
