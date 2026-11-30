package management

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)


type UploadState string

const (
	UploadStateUploading  UploadState = "UPLOADING"
	UploadStateStaged     UploadState = "STAGED"
	UploadStateCommitted  UploadState = "COMMITTED"
	UploadStateRejected   UploadState = "REJECTED"
	UploadStateExpired    UploadState = "EXPIRED"
	UploadStateSuperseded UploadState = "SUPERSEDED"
)


var ErrKnownRevisionAhead = errors.New("known configuration revision is ahead of assigned revision")

type HeartbeatResult struct {
	ServerTime           time.Time
	LatestConfigRevision int64
}

type ConfigResult struct {
	Revision    int64
	Config      json.RawMessage
	UpdatedAt   time.Time
	NotModified bool
}

type AgentConfig struct {
	ID        string
	AgentID   string
	Revision  int64
	Config    json.RawMessage
	CreatedAt time.Time
	UpdatedAt time.Time
}

type AgentRepository interface {
	UpdateLastSeen(ctx context.Context, agentID string, at time.Time) error
}

type AgentConfigRepository interface {
	GetLatest(ctx context.Context, agentID string) (AgentConfig, error)
	UpdateAppliedRevision(ctx context.Context, agentID string, appliedRevision int64) error
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (AgentConfig, error)
}

