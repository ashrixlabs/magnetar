package grpc

import (
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const DefaultUploadRetryAfter = 500 * time.Millisecond

func resourceExhaustedWithRetry(
	message string,
	retryAfter time.Duration,
) error {
	if retryAfter <= 0 {
		retryAfter = DefaultUploadRetryAfter
	}

	st := status.New(codes.ResourceExhausted, message)

	withDetails, err := st.WithDetails(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(retryAfter),
	})
	if err != nil {
		// Preserve the correct gRPC status even if attaching optional
		// retry metadata unexpectedly fails.
		return st.Err()
	}

	return withDetails.Err()
}
