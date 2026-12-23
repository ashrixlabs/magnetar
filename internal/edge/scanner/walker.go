package scanner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const directoryBatchSize = 128

type WalkStats struct {
	Files              int64
	Directories        int64
	SkippedNonUTF8     int64
	SkippedSymlinks    int64
	SkippedSpecial     int64
	SkippedDisappeared int64
}

// Walk traverses a source directory using an already-open root descriptor.
//
// rootFD remains owned by the caller.
// emit receives normalized, UTF-8 relative paths for regular files.
//
// A non-nil error means the traversal was incomplete.
func Walk(ctx context.Context, rootFD int, emit func(relativePath string) error) (WalkStats, error) {
	var stats WalkStats

	if ctx == nil {
		return stats, errors.New("context is required")
	}

	if rootFD < 0 {
		return stats, errors.New("invalid source root descriptor")
	}

	if emit == nil {
		return stats, errors.New("file callback is required")
	}

	if err := ctx.Err(); err != nil {
		return stats, err
	}

	err := walkDirectory(ctx, rootFD, ".", emit, &stats)
	if err != nil {
		return stats, err
	}

	return stats, nil
}

func walkDirectory(
	ctx context.Context,
	rootFD int,
	relativeDir string,
	emit func(string) error,
	stats *WalkStats,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	fd, err := openDirectory(rootFD, relativeDir)
	if err != nil {
		return fmt.Errorf(
			"open source directory %q: %w",
			relativeDir,
			err,
		)
	}

	dir := os.NewFile(uintptr(fd), relativeDir)
	if dir == nil {
		_ = unix.Close(fd)
		return fmt.Errorf("create directory handle for %q", relativeDir)
	}

	stats.Directories++

	defer dir.Close()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		entries, readErr := dir.ReadDir(directoryBatchSize)

		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}

			name := entry.Name()

			if !utf8.ValidString(name) {
				stats.SkippedNonUTF8++
				continue
			}

			relativePath := name
			if relativeDir != "." {
				relativePath = path.Join(relativeDir, name)
			}

			if err := inspectEntry(
				ctx,
				rootFD,
				relativePath,
				emit,
				stats,
			); err != nil {
				return err
			}
		}

		if errors.Is(readErr, io.EOF) {
			return nil
		}

		if readErr != nil {
			return fmt.Errorf(
				"read source directory %q: %w",
				relativeDir,
				readErr,
			)
		}
	}
}

func inspectEntry(
	ctx context.Context,
	rootFD int,
	relativePath string,
	emit func(string) error,
	stats *WalkStats,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	fd, err := unix.Openat2(rootFD, relativePath, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH |
			unix.RESOLVE_NO_SYMLINKS |
			unix.RESOLVE_NO_MAGICLINKS,
	})

	if err != nil {
		switch {
		case errors.Is(err, unix.ELOOP):
			stats.SkippedSymlinks++
			return nil

		case errors.Is(err, unix.ENOENT):
			stats.SkippedDisappeared++
			return nil

		default:
			return fmt.Errorf(
				"inspect source entry %q: %w",
				relativePath,
				err,
			)
		}
	}

	var info unix.Stat_t
	statErr := unix.Fstat(fd, &info)
	closeErr := unix.Close(fd)

	if statErr != nil {
		return fmt.Errorf(
			"stat source entry %q: %w",
			relativePath,
			statErr,
		)
	}

	if closeErr != nil {
		return fmt.Errorf(
			"close source entry descriptor %q: %w",
			relativePath,
			closeErr,
		)
	}

	switch info.Mode & unix.S_IFMT {
	case unix.S_IFDIR:
		return walkDirectory(
			ctx,
			rootFD,
			relativePath,
			emit,
			stats,
		)

	case unix.S_IFREG:
		if err := emit(relativePath); err != nil {
			return fmt.Errorf(
				"emit discovered file %q: %w",
				relativePath,
				err,
			)
		}

		stats.Files++
		return nil

	default:
		stats.SkippedSpecial++
		return nil
	}
}

func openDirectory(rootFD int, relativePath string) (int, error) {
	return unix.Openat2(rootFD, relativePath, &unix.OpenHow{
		Flags: unix.O_RDONLY |
			unix.O_DIRECTORY |
			unix.O_CLOEXEC |
			unix.O_NOFOLLOW,

		Resolve: unix.RESOLVE_BENEATH |
			unix.RESOLVE_NO_SYMLINKS |
			unix.RESOLVE_NO_MAGICLINKS,
	})
}
