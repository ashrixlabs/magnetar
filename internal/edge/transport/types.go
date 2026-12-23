package transport

import (
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type InitRequest struct {
	SourceID   string
	Path       string
	Generation int64
	Size       int64
	SHA256     []byte
	MtimeNS    int64
	CtimeNS    int64
}

type InitReply struct {
	SessionID     string
	Offset        int64
	AlreadyStored bool
}



type ConfigReply struct {
	Revision       int64
	Sources        []state.Source
	UpdatedAt      time.Time 
}

type HeartbeatReply struct {
	ServerTime           *timestamppb.Timestamp
	LatestConfigRevision int64
}

// Retry information supplied by the server.
type RetryAfterError struct {
	Duration time.Duration
	Cause    error
}

func (e *RetryAfterError) Error() string {
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return "server requested retry"
}

func (e *RetryAfterError) Unwrap() error {
	return e.Cause
}
