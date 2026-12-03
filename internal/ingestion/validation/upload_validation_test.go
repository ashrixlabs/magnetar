package validation

import (
	"errors"
	"testing"
)

type initUploadValidationInput struct {
	sourceID              string
	relativePath          string
	observationGeneration int64
	expectedSize          int64
	expectedSHA256        []byte
}

func validInitUploadRequest() initUploadValidationInput {
	return initUploadValidationInput{
		sourceID:              "source-id",
		relativePath:          "documents/report.pdf",
		observationGeneration: 1,
		expectedSize:          1024,
		expectedSHA256:        make([]byte, SHA256Size),
	}
}

func TestValidateInitUploadRequest(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*initUploadValidationInput)
		wantErr error
	}{
		{
			name: "valid request",
		},
		{
			name: "missing source",
			mutate: func(input *initUploadValidationInput) {
				input.sourceID = ""
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "empty path",
			mutate: func(input *initUploadValidationInput) {
				input.relativePath = ""
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "absolute path",
			mutate: func(input *initUploadValidationInput) {
				input.relativePath = "/etc/passwd"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "parent traversal",
			mutate: func(input *initUploadValidationInput) {
				input.relativePath = "../secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "non-clean path",
			mutate: func(input *initUploadValidationInput) {
				input.relativePath = "documents/../secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "nul byte",
			mutate: func(input *initUploadValidationInput) {
				input.relativePath = "documents/\x00secret"
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "zero generation",
			mutate: func(input *initUploadValidationInput) {
				input.observationGeneration = 0
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "negative size",
			mutate: func(input *initUploadValidationInput) {
				input.expectedSize = -1
			},
			wantErr: ErrInvalidUploadRequest,
		},
		{
			name: "invalid sha256 length",
			mutate: func(input *initUploadValidationInput) {
				input.expectedSHA256 = []byte{1, 2, 3}
			},
			wantErr: ErrInvalidUploadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := validInitUploadRequest()
			if tt.mutate != nil {
				tt.mutate(&input)
			}

			err := ValidateInitUploadRequest(
				input.sourceID,
				input.relativePath,
				input.observationGeneration,
				input.expectedSize,
				input.expectedSHA256,
			)

			if tt.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("expected %v, got %v", tt.wantErr, err)
			}
		})
	}
}
