package repository

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

var (
	ErrNotFound               = errors.New("repository record not found")
	ErrConflict               = errors.New("repository conflict")
	ErrInvalidConfig          = errors.New("invalid agent config")
	ErrRevisionNotPublished   = errors.New("configuration revision has not been published")
	ErrConfigRevisionOverflow = errors.New("configuration revision overflow")
)

type UploadObservation struct {
	Generation int64
	Size       int64
	SHA256     []byte
	MtimeNS    int64
	CtimeNS    int64
}

type UploadFinalizationState struct {
	State          ingestion.UploadState
	ExpectedSize   int64
	DurableOffset  int64
	ExpectedSHA256 []byte
	ExpiresAt      time.Time
}

func BytesEqual(a, b []byte) bool {
	return bytes.Equal(a, b)
}

func SameUploadObservation(a, b UploadObservation) bool {
	return a.Generation == b.Generation &&
		a.Size == b.Size &&
		a.MtimeNS == b.MtimeNS &&
		a.CtimeNS == b.CtimeNS &&
		BytesEqual(a.SHA256, b.SHA256)
}

func ValidateCommitPromotionParams(params ingestion.CommitVersionParams) error {
	if params.SessionID == "" || params.AgentID == "" ||
		params.SourceID == "" || params.RelativePath == "" {
		return fmt.Errorf("commit promotion: missing identity fields")
	}
	if params.ObservationGeneration <= 0 {
		return fmt.Errorf("commit promotion: invalid observation generation")
	}
	if params.SizeBytes < 0 {
		return fmt.Errorf("commit promotion: negative size")
	}
	if len(params.ContentSHA256) != 32 {
		return fmt.Errorf("commit promotion: SHA-256 must be 32 bytes")
	}
	if params.ObjectKey == "" {
		return fmt.Errorf("commit promotion: object key is required")
	}
	if params.Now.IsZero() {
		return fmt.Errorf("commit promotion: timestamp is required")
	}
	return nil
}

func ValidateMarkUploadStagedParams(params ingestion.MarkUploadStagedParams) error {
	if params.AgentID == "" || params.SessionID == "" || len(params.ExpectedSHA256) != 32 {
		return ingestion.ErrInvalidUploadRequest
	}
	return nil
}

func ValidateUploadSessionIdentity(agentID, sessionID string) error {
	if agentID == "" || sessionID == "" {
		return ingestion.ErrUploadSessionNotFound
	}
	return nil
}

func ValidateAdvanceUploadOffsetParams(params ingestion.AdvanceUploadOffsetParams) error {
	if err := ValidateUploadSessionIdentity(params.AgentID, params.SessionID); err != nil {
		return err
	}
	if params.ExpectedOffset < 0 || params.NewOffset <= params.ExpectedOffset {
		return ingestion.ErrInvalidUploadOffset
	}
	return nil
}

func ValidateRecoveryOffset(expectedOffset int64) error {
	if expectedOffset < 0 {
		return ingestion.ErrInvalidUploadOffset
	}
	return nil
}

func ValidateListStagedLimit(limit int) error {
	if limit <= 0 {
		return fmt.Errorf("list staged uploads: limit must be positive")
	}
	return nil
}

func ValidateVersionListLimit(limit int) error {
	if limit <= 0 {
		return errors.New("version list limit must be positive")
	}
	return nil
}

// ValidateAgentConfig verifies that an agent configuration payload is a non-empty JSON object.
func ValidateAgentConfig(config json.RawMessage) error {
	if len(config) == 0 {
		return fmt.Errorf("%w: config is empty", ErrInvalidConfig)
	}

	if !json.Valid(config) {
		return fmt.Errorf("%w: invalid agent configuration JSON", ErrInvalidConfig)
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(config, &object); err != nil || object == nil {
		return fmt.Errorf("%w: agent configuration must be a JSON object", ErrInvalidConfig)
	}

	return nil
}

func ClassifyUploadFinalizationTransition(
	current UploadFinalizationState,
	target ingestion.UploadState,
	expectedSHA256 []byte,
	now time.Time,
) error {
	if !BytesEqual(current.ExpectedSHA256, expectedSHA256) {
		return ingestion.ErrUploadObservationConflict
	}
	if current.DurableOffset != current.ExpectedSize {
		return ingestion.ErrUploadIncomplete
	}
	if current.State == target {
		return nil
	}
	if current.State != ingestion.UploadStateUploading {
		return ingestion.ErrUploadSessionNotActive
	}
	if target == ingestion.UploadStateStaged && !current.ExpiresAt.After(now) {
		return ingestion.ErrUploadSessionExpired
	}
	return ingestion.ErrUploadSessionNotActive
}
