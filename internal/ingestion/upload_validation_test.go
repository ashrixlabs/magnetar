package ingestion

import (
	"errors"
	"testing"

	"github.com/google/uuid"
)

func validInitUploadRequest() InitUploadRequest {
	return InitUploadRequest{
		AgentID:               uuid.NewString(),
		SourceID:              uuid.New().String(),
		RelativePath:          "documents/report.pdf",
		ObservationGeneration: 1,
		ExpectedSize:          1024,
		ExpectedSHA256:        make([]byte, SHA256Size),
		SourceMtimeNS:         100,
		SourceCtimeNS:         100,
	}
}

func TestValidateInitUploadRequest(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*InitUploadRequest)
		wantErr error
	}{
		{
			name: "valid request",
		},
		{
			name: "missing source",
			mutate: func(r *InitUploadRequest) {
				r.SourceID = ""
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "empty path",
			mutate: func(r *InitUploadRequest) {
				r.RelativePath = ""
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "absolute path",
			mutate: func(r *InitUploadRequest) {
				r.RelativePath = "/etc/passwd"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "parent traversal",
			mutate: func(r *InitUploadRequest) {
				r.RelativePath = "../secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "non-clean path",
			mutate: func(r *InitUploadRequest) {
				r.RelativePath = "documents/../secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "nul byte",
			mutate: func(r *InitUploadRequest) {
				r.RelativePath = "documents/\x00secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "zero generation",
			mutate: func(r *InitUploadRequest) {
				r.ObservationGeneration = 0
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "negative size",
			mutate: func(r *InitUploadRequest) {
				r.ExpectedSize = -1
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "invalid sha256 length",
			mutate: func(r *InitUploadRequest) {
				r.ExpectedSHA256 = []byte{1, 2, 3}
			},
			wantErr: ErrInvalidUploadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := validInitUploadRequest()
			if tt.mutate != nil {
				tt.mutate(&req)
			}

			err := ValidateInitUploadRequest(req)

			if tt.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("expected %v, got %v", tt.wantErr, err)
			}
		})
	}
}
