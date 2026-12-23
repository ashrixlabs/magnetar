package transport

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestMapError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{
			name: "unauthenticated",
			err:  status.Error(codes.Unauthenticated, "invalid credential"),
			want: ErrPaused,
		},
		{
			name: "permission denied",
			err:  status.Error(codes.PermissionDenied, "agent not authorized"),
			want: ErrForbidden,
		},
		{
			name: "invalid argument",
			err:  status.Error(codes.InvalidArgument, "invalid chunk"),
			want: ErrRejected,
		},
		{
			name: "aborted",
			err:  status.Error(codes.Aborted, "concurrent operation"),
			want: ErrConflict,
		},
		{
			name: "data loss",
			err:  status.Error(codes.DataLoss, "integrity failure"),
			want: ErrIntegrity,
		},
		{
			name: "unavailable",
			err:  status.Error(codes.Unavailable, "server unavailable"),
			want: ErrUnavailable,
		},
		{
			name: "deadline exceeded",
			err:  status.Error(codes.DeadlineExceeded, "request timed out"),
			want: ErrTimeout,
		},
		{
			name: "not found",
			err:  status.Error(codes.NotFound, "upload session not found"),
			want: ErrNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapError(tt.err)

			if !errors.Is(got, tt.want) {
				t.Fatalf("mapError() = %v, want error matching %v", got, tt.want)
			}
		})
	}
}

func TestMapErrorFailedPreconditionReasons(t *testing.T) {
	tests := []struct {
		name   string
		reason string
		want   error
	}{
		{
			name:   "stale observation",
			reason: "STALE_OBSERVATION",
			want:   ErrNewObservation,
		},
		{
			name:   "expired session",
			reason: "SESSION_EXPIRED",
			want:   ErrNewObservation,
		},
		{
			name:   "session conflict",
			reason: "SESSION_CONFLICT",
			want:   ErrConflict,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := status.New(codes.FailedPrecondition, "operation cannot proceed").
				WithDetails(&errdetails.ErrorInfo{
					Reason: tt.reason,
					Domain: "magnetar",
				})
			if err != nil {
				t.Fatalf("attach error details: %v", err)
			}

			got := mapError(st.Err())

			if !errors.Is(got, tt.want) {
				t.Fatalf("mapError() = %v, want error matching %v", got, tt.want)
			}
		})
	}
}

func TestMapErrorResourceExhaustedWithRetryInfo(t *testing.T) {
	retryDelay := 3 * time.Second

	st, err := status.New(codes.ResourceExhausted, "upload capacity temporarily exhausted").
		WithDetails(&errdetails.RetryInfo{
			RetryDelay: durationpb.New(retryDelay),
		})
	if err != nil {
		t.Fatalf("attach retry info: %v", err)
	}

	got := mapError(st.Err())

	if !errors.Is(got, ErrBackpressure) {
		t.Fatalf("expected ErrBackpressure, got %v", got)
	}

	var retryErr *RetryAfterError
	if !errors.As(got, &retryErr) {
		t.Fatalf("expected RetryAfterError, got %T", got)
	}

	if retryErr.Duration != retryDelay {
		t.Fatalf("retry duration: got %s, want %s",
			retryErr.Duration, retryDelay)
	}
}

func TestMapErrorResourceExhaustedWithoutRetryInfo(t *testing.T) {
	got := mapError(
		status.Error(codes.ResourceExhausted, "file exceeds configured maximum size"),
	)

	if !errors.Is(got, ErrRejected) {
		t.Fatalf("expected ErrRejected, got %v", got)
	}

	if errors.Is(got, ErrBackpressure) {
		t.Fatalf("permanent rejection must not be classified as backpressure: %v", got)
	}
}

func TestMapErrorNil(t *testing.T) {
	if got := mapError(nil); got != nil {
		t.Fatalf("mapError(nil) = %v, want nil", got)
	}
}

func TestRetryAfterErrorUnwrap(t *testing.T) {
	cause := ErrBackpressure

	err := &RetryAfterError{
		Duration: 2 * time.Second,
		Cause:    cause,
	}

	if !errors.Is(err, ErrBackpressure) {
		t.Fatalf("RetryAfterError should unwrap to ErrBackpressure")
	}
}
