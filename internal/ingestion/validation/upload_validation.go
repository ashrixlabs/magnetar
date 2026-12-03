package validation

import (
	"fmt"
	"path"
	"strings"
	"unicode/utf8"
)

const SHA256Size = 32

func ValidateInitUploadRequest(sourceID, relativePath string, observationGeneration, expectedSize int64, expectedSHA256 []byte) error {
	if sourceID == "" {
		return fmt.Errorf("%w: source_id is required", ErrInvalidUploadRequest)
	}

	if relativePath == "" {
		return fmt.Errorf("%w: relative_path is required", ErrInvalidUploadRequest)
	}

	if !utf8.ValidString(relativePath) {
		return fmt.Errorf("%w: relative_path must be valid UTF-8", ErrInvalidUploadRequest)
	}

	if strings.ContainsRune(relativePath, '\x00') {
		return fmt.Errorf("%w: relative_path contains NUL", ErrInvalidUploadRequest)
	}

	if strings.HasPrefix(relativePath, "/") ||
		path.IsAbs(relativePath) ||
		path.Clean(relativePath) != relativePath ||
		relativePath == "." ||
		relativePath == ".." ||
		strings.HasPrefix(relativePath, "../") {
		return fmt.Errorf("%w: relative_path must be a clean relative path", ErrInvalidUploadRequest)
	}

	if observationGeneration <= 0 {
		return fmt.Errorf("%w: observation_generation must be positive", ErrInvalidUploadRequest)
	}

	if expectedSize < 0 {
		return fmt.Errorf("%w: expected_size cannot be negative", ErrInvalidUploadRequest)
	}

	if len(expectedSHA256) != SHA256Size {
		return fmt.Errorf("%w: expected_sha256 must contain 32 bytes", ErrInvalidUploadRequest)
	}

	return nil
}
