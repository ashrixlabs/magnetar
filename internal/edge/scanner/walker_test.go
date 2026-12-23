package scanner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"golang.org/x/sys/unix"
)

func TestWalk_DiscoversRegularFiles(t *testing.T) {
	root := t.TempDir()

	if err := os.Mkdir(filepath.Join(root, "documents"), 0700); err != nil {
		t.Fatal(err)
	}

	files := []string{
		"first.txt",
		"documents/second.txt",
	}

	for _, name := range files {
		if err := os.WriteFile(
			filepath.Join(root, name),
			[]byte("content"),
			0600,
		); err != nil {
			t.Fatal(err)
		}
	}

	rootFD := openTestRoot(t, root)

	var discovered []string

	stats, err := Walk(
		context.Background(),
		rootFD,
		func(relativePath string) error {
			discovered = append(discovered, relativePath)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Walk: %v", err)
	}

	sort.Strings(discovered)
	sort.Strings(files)

	if !reflect.DeepEqual(discovered, files) {
		t.Fatalf("discovered %v, want %v", discovered, files)
	}

	if stats.Files != 2 {
		t.Errorf("Files = %d, want 2", stats.Files)
	}

	if stats.Directories != 2 {
		t.Errorf("Directories = %d, want 2", stats.Directories)
	}
}

func TestWalk_SkipsSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(outside, "secret.txt"),
		[]byte("secret"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(
		filepath.Join(outside, "secret.txt"),
		filepath.Join(root, "secret-link"),
	); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(
		outside,
		filepath.Join(root, "external"),
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	var discovered []string

	stats, err := Walk(
		context.Background(),
		rootFD,
		func(relativePath string) error {
			discovered = append(discovered, relativePath)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Walk: %v", err)
	}

	if len(discovered) != 0 {
		t.Fatalf("unexpected files: %v", discovered)
	}

	if stats.SkippedSymlinks != 2 {
		t.Errorf(
			"SkippedSymlinks = %d, want 2",
			stats.SkippedSymlinks,
		)
	}
}

func TestWalk_SkipsSpecialFiles(t *testing.T) {
	root := t.TempDir()

	if err := unix.Mkfifo(filepath.Join(root, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	var discovered []string

	stats, err := Walk(
		context.Background(),
		rootFD,
		func(relativePath string) error {
			discovered = append(discovered, relativePath)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Walk: %v", err)
	}

	if len(discovered) != 0 {
		t.Fatalf("unexpected files: %v", discovered)
	}

	if stats.SkippedSpecial != 1 {
		t.Errorf("SkippedSpecial = %d, want 1", stats.SkippedSpecial)
	}
}

func TestWalk_PropagatesCallbackError(t *testing.T) {
	root := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(root, "file.txt"),
		[]byte("content"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	expected := errors.New("observation failed")

	_, err := Walk(
		context.Background(),
		rootFD,
		func(string) error {
			return expected
		},
	)

	if !errors.Is(err, expected) {
		t.Fatalf("error = %v, want %v", err, expected)
	}
}

func TestWalk_CanceledContext(t *testing.T) {
	root := t.TempDir()
	rootFD := openTestRoot(t, root)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := Walk(
		ctx,
		rootFD,
		func(string) error {
			t.Fatal("callback should not be called")
			return nil
		},
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestWalk_RejectsNilCallback(t *testing.T) {
	root := t.TempDir()
	rootFD := openTestRoot(t, root)

	_, err := Walk(context.Background(), rootFD, nil)

	if err == nil {
		t.Fatal("expected callback validation error")
	}
}