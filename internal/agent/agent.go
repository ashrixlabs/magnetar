package agent

import (
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrInvalidCredential = errors.New("invalid credential")
	ErrUnauthenticated   = errors.New("unauthenticated")
	ErrAgentDisabled     = errors.New("agent disabled")
	ErrAgentExpired      = errors.New("credential expired disabled")
	ErrPrincipalNotFound = errors.New("authenticated principal not found")
	ErrNotFound          = errors.New("not found")
	ErrSourceInUse       = errors.New("source has historical versions or upload sessions")
)

type AgentStatus string

const (
	AgentStatusActive   AgentStatus = "ACTIVE"
	AgentStatusDisabled AgentStatus = "DISABLED"
)

type IssuedAgent struct {
	ID                  string
	Name                string
	Status              AgentStatus
	CredentialText      string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
}

type CreateAgentParams struct {
	ID                  string
	Name                string
	CredentialExpiresAt time.Time
}

type RotateAgentCredentialParams struct {
	ID                  string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
}

type Agent struct {
	ID                  string
	Name                string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
	Status              AgentStatus
	ConfigRevision      int64
	LastSeenAt          *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type CreateSourceParams struct {
	ID              string
	AgentID         string
	Name            string
	RootPathLabel   string
	ScanIntervalSec int32
	MaxFileBytes    int64
}

type Source struct {
	ID              string
	AgentID         string
	Name            string
	RootPathLabel   string
	Enabled         bool
	ScanIntervalSec int32
	MaxFileBytes    int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type ListAgentsFilter struct {
	Limit  int
	Cursor string
}

type ListAgentsResult struct {
	Items      []Agent
	NextCursor string
}

type ListSourcesFilter struct {
	AgentID  string
	IsActive *bool
	Limit    int
	Cursor   string
}

type ListSourcesResult struct {
	Items      []Source
	NextCursor string
}

type UpdateSourceParams struct {
	ID              string
	Name            *string
	RootPathLabel   *string
	IsActive        *bool
	ScanIntervalSec *int32
	MaxFileBytes    *int64
}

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

type ParsedConfig struct {
	Sources []Source `json:"sources"`
}

type ConfigResult struct {
	Revision    int64
	Config      ParsedConfig
	UpdatedAt   time.Time
	NotModified bool
}

type AgentParsedConfig struct {
	ID        string
	AgentID   string
	Revision  int64
	Config    ParsedConfig
	CreatedAt time.Time
	UpdatedAt time.Time
}

type AgentConfig struct {
	ID        string
	AgentID   string
	Revision  int64
	Config    json.RawMessage
	CreatedAt time.Time
	UpdatedAt time.Time
}

type ListConfigRevisionsResult struct {
	Items      []AgentConfig
	NextCursor string
}
