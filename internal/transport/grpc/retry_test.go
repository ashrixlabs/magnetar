package grpc

import (
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestResourceExhaustedWithRetry(t *testing.T) {
	tests := []struct {
		name      string
		delay     time.Duration
		wantDelay time.Duration
	}{
		{
			name:      "default delay",
			delay:     0,
			wantDelay: DefaultUploadRetryAfter,
		},
		{
			name:      "custom delay",
			delay:     2 * time.Second,
			wantDelay: 2 * time.Second,
		},
		{
			name:      "negative delay uses default",
			delay:     -time.Second,
			wantDelay: DefaultUploadRetryAfter,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := resourceExhaustedWithRetry(
				"temporary upload pressure",
				tt.delay,
			)

			st := status.Convert(err)

			if st.Code() != codes.ResourceExhausted {
				t.Fatalf("expected ResourceExhausted, got %s", st.Code())
			}

			var retryInfo *errdetails.RetryInfo

			for _, detail := range st.Details() {
				if info, ok := detail.(*errdetails.RetryInfo); ok {
					retryInfo = info
					break
				}
			}

			if retryInfo == nil {
				t.Fatal("expected RetryInfo detail")
			}

			got := retryInfo.RetryDelay.AsDuration()
			if got != tt.wantDelay {
				t.Fatalf("expected retry delay %s, got %s", tt.wantDelay, got)
			}
		})
	}
}
