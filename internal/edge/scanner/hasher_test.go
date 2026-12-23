package scanner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func openTestRoot(t *testing.T, root string) int {
	t.Helper()

	fd, err := unix.Open(
		root,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		t.Fatalf("open test root: %v", err)
	}

	t.Cleanup(func() {
		if err := unix.Close(fd); err != nil {
			t.Errorf("close test root: %v", err)
		}
	})

	return fd
}

func TestHashFile_RegularFile(t *testing.T) {
	root := t.TempDir()

	content := []byte("magnetar scanner test")
	if err := os.WriteFile(
		filepath.Join(root, "document.txt"),
		content,
		0600,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	got, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"document.txt",
		1024,
	)
	if err != nil {
		t.Fatalf("HashFile: %v", err)
	}

	expected := sha256.Sum256(content)

	if got.SourceID != "source-1" {
		t.Errorf("SourceID = %q, want source-1", got.SourceID)
	}

	if got.RelativePath != "document.txt" {
		t.Errorf("RelativePath = %q", got.RelativePath)
	}

	if got.Size != int64(len(content)) {
		t.Errorf("Size = %d, want %d", got.Size, len(content))
	}

	if hex.EncodeToString(got.SHA256) != hex.EncodeToString(expected[:]) {
		t.Errorf("SHA256 mismatch")
	}

	if got.MtimeNS == 0 {
		t.Error("MtimeNS should be populated")
	}

	if got.CtimeNS == 0 {
		t.Error("CtimeNS should be populated")
	}
}

func TestHashFile_EmptyFile(t *testing.T) {
	root := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(root, "empty.txt"),
		nil,
		0600,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	got, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"empty.txt",
		1024,
	)
	if err != nil {
		t.Fatalf("HashFile: %v", err)
	}

	expected := sha256.Sum256(nil)

	if got.Size != 0 {
		t.Errorf("Size = %d, want 0", got.Size)
	}

	if hex.EncodeToString(got.SHA256) != hex.EncodeToString(expected[:]) {
		t.Error("empty file SHA256 mismatch")
	}
}

func TestHashFile_ExceedsMaximumSize(t *testing.T) {
	root := t.TempDir()

	content := []byte("this file is too large")
	if err := os.WriteFile(
		filepath.Join(root, "large.txt"),
		content,
		0600,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"large.txt",
		5,
	)

	if err == nil {
		t.Fatal("expected maximum size error")
	}
}

func TestHashFile_MissingFile(t *testing.T) {
	root := t.TempDir()
	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"missing.txt",
		1024,
	)

	if err == nil {
		t.Fatal("expected missing file error")
	}
}

func TestHashFile_RejectsSymlink(t *testing.T) {
	root := t.TempDir()

	target := filepath.Join(root, "target.txt")
	link := filepath.Join(root, "link.txt")

	if err := os.WriteFile(target, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"link.txt",
		1024,
	)

	if err == nil {
		t.Fatal("expected symlink rejection")
	}
}

func TestHashFile_RejectsSymlinkDirectory(t *testing.T) {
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
		outside,
		filepath.Join(root, "external"),
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"external/secret.txt",
		1024,
	)

	if err == nil {
		t.Fatal("expected symlink directory rejection")
	}
}

func TestHashFile_RejectsTraversalPaths(t *testing.T) {
	root := t.TempDir()
	rootFD := openTestRoot(t, root)

	tests := []string{
		"",
		".",
		"..",
		"../secret.txt",
		"subdir/../../secret.txt",
		"/etc/passwd",
		"./document.txt",
		"subdir/../document.txt",
	}

	for _, relativePath := range tests {
		t.Run(relativePath, func(t *testing.T) {
			_, err := HashFile(
				context.Background(),
				rootFD,
				"source-1",
				relativePath,
				1024,
			)

			if err == nil {
				t.Fatalf("expected rejection for %q", relativePath)
			}
		})
	}
}

func TestHashFile_RejectsDirectory(t *testing.T) {
	root := t.TempDir()

	if err := os.Mkdir(
		filepath.Join(root, "directory"),
		0700,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"directory",
		1024,
	)

	if err == nil {
		t.Fatal("expected directory rejection")
	}
}

func TestHashFile_RejectsFIFO(t *testing.T) {
	root := t.TempDir()

	fifo := filepath.Join(root, "pipe")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	_, err := HashFile(
		context.Background(),
		rootFD,
		"source-1",
		"pipe",
		1024,
	)

	if err == nil {
		t.Fatal("expected FIFO rejection")
	}
}

func TestHashFile_CanceledContext(t *testing.T) {
	root := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(root, "document.txt"),
		[]byte("content"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	rootFD := openTestRoot(t, root)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := HashFile(
		ctx,
		rootFD,
		"source-1",
		"document.txt",
		1024,
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}