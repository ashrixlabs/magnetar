package transport

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrPaused         = errors.New("agent operations paused")
	ErrRejected       = errors.New("operation rejected")
	ErrBackpressure   = errors.New("server backpressure")
	ErrNewObservation = errors.New("observation is no longer current")
	ErrIntegrity      = errors.New("data integrity failure")
	ErrUnavailable    = errors.New("server unavailable")
	ErrTimeout        = errors.New("server request timed out")
	ErrNotFound       = errors.New("remote resource not found")
	ErrConflict       = errors.New("remote operation conflict")
	ErrForbidden      = errors.New("operation forbidden")
)

const (
	ReasonStaleObservation = "STALE_OBSERVATION"
	ReasonSessionExpired   = "SESSION_EXPIRED"
	ReasonSessionConflict  = "SESSION_CONFLICT"
)

func wrap(kind, cause error) error {
	return fmt.Errorf("%w: %w", kind, cause)
}

func mapError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	switch st.Code() {
	case codes.Unauthenticated:
		return wrap(ErrPaused, err)

	case codes.PermissionDenied:
		return wrap(ErrForbidden, err)

	case codes.InvalidArgument:
		return wrap(ErrRejected, err)

	case codes.ResourceExhausted:
		if delay, found := retryDelay(st); found {
			return &RetryAfterError{
				Duration: delay,
				Cause:    wrap(ErrBackpressure, err),
			}
		}
		return wrap(ErrRejected, err)

	case codes.Aborted:
		return wrap(ErrConflict, err)

	case codes.FailedPrecondition:
		switch errorReason(st) {
		case ReasonStaleObservation, ReasonSessionExpired:
			return wrap(ErrNewObservation, err)
		case ReasonSessionConflict:
			return wrap(ErrConflict, err)
		default:
			return wrap(ErrRejected, err)
		}

	case codes.DataLoss:
		return wrap(ErrIntegrity, err)

	case codes.Unavailable:
		return wrap(ErrUnavailable, err)

	case codes.DeadlineExceeded:
		return wrap(ErrTimeout, err)

	case codes.NotFound:
		return wrap(ErrNotFound, err)

	default:
		return err
	}
}

func retryDelay(st *status.Status) (time.Duration, bool) {
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.RetryInfo)
		if !ok || info.GetRetryDelay() == nil {
			continue
		}

		delay := info.GetRetryDelay().AsDuration()
		if delay < 0 {
			continue
		}

		return delay, true
	}

	return 0, false
}

func errorReason(st *status.Status) string {
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok {
			return info.GetReason()
		}
	}

	return ""
}
