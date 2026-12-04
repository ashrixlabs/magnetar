package ingestion

import (
	"context"
	"io"
	// "errors"
	"time"
)


// CommitPromotionParams describes the single logical commit that follows
// successful S3 promotion.
type CommitVersionParams struct {
	SessionID             string
	AgentID               string
	SourceID              string
	RelativePath          string
	ObservationGeneration int64

	SizeBytes     int64
	ContentSHA256 []byte
	ObjectKey     string

	SourceMtimeNS int64
	SourceCtimeNS int64

	Now time.Time
}


// ObjectStore handles immutable content objects.
//
// Put must not silently overwrite an existing object with different content.
// Verify must establish that the remote object's actual content matches
// the expected SHA-256 and size.
type ObjectStore interface {
	Verify(ctx context.Context, objectKey string, expectedSHA256 []byte, expectedSize int64) (exists bool, err error)
	Put(ctx context.Context, objectKey string, reader io.Reader, size int64, sha256 []byte) error
}
