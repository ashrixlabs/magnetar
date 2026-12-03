package ingestion

import (
	"fmt"
	"path"
	"strings"
	"unicode/utf8"

	// "github.com/ashrixlabs/magnetar/internal/ingestion"
)

const SHA256Size = 32

func ValidateInitUploadRequest(req InitUploadRequest) error {
	if req.SourceID == "" {
		return fmt.Errorf("%w: source_id is required", ErrInvalidUploadRequest)
	}

	if req.RelativePath == "" {
		return fmt.Errorf("%w: relative_path is required", ErrInvalidUploadRequest)
	}

	if !utf8.ValidString(req.RelativePath) {
		return fmt.Errorf("%w: relative_path must be valid UTF-8", ErrInvalidUploadRequest)
	}

	if strings.ContainsRune(req.RelativePath, '\x00') {
		return fmt.Errorf("%w: relative_path contains NUL", ErrInvalidUploadRequest)
	}

	if strings.HasPrefix(req.RelativePath, "/") ||
		path.IsAbs(req.RelativePath) ||
		path.Clean(req.RelativePath) != req.RelativePath ||
		req.RelativePath == "." ||
		req.RelativePath == ".." ||
		strings.HasPrefix(req.RelativePath, "../") {
		return fmt.Errorf("%w: relative_path must be a clean relative path", ErrInvalidUploadRequest)
	}

	if req.ObservationGeneration <= 0 {
		return fmt.Errorf("%w: observation_generation must be positive", ErrInvalidUploadRequest)
	}

	if req.ExpectedSize < 0 {
		return fmt.Errorf("%w: expected_size cannot be negative", ErrInvalidUploadRequest)
	}

	if len(req.ExpectedSHA256) != SHA256Size {
		return fmt.Errorf("%w: expected_sha256 must contain 32 bytes", ErrInvalidUploadRequest)
	}

	return nil
}
