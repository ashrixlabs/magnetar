package ingestion

// import "testing"

// func TestUploadState_IsTerminal(t *testing.T) {
// 	tests := []struct {
// 		name     string
// 		state    UploadState
// 		expected bool
// 	}{
// 		{
// 			name:     "uploading is not terminal",
// 			state:    UploadStateUploading,
// 			expected: false,
// 		},
// 		{
// 			name:     "staged is not terminal",
// 			state:    UploadStateStaged,
// 			expected: false,
// 		},
// 		{
// 			name:     "committed is terminal",
// 			state:    UploadStateCommitted,
// 			expected: true,
// 		},
// 		{
// 			name:     "rejected is terminal",
// 			state:    UploadStateRejected,
// 			expected: true,
// 		},
// 		{
// 			name:     "expired is terminal",
// 			state:    UploadStateExpired,
// 			expected: true,
// 		},
// 		{
// 			name:     "superseded is terminal",
// 			state:    UploadStateSuperseded,
// 			expected: true,
// 		},
// 		{
// 			name:     "unknown state is not terminal",
// 			state:    UploadState("UNKNOWN"),
// 			expected: false,
// 		},
// 	}

// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			if got := tt.state.IsTerminal(); got != tt.expected {
// 				t.Fatalf("IsTerminal() = %v, want %v", got, tt.expected)
// 			}
// 		})
// 	}
// }

// func TestUploadState_CanReceiveChunks(t *testing.T) {
// 	tests := []struct {
// 		name     string
// 		state    UploadState
// 		expected bool
// 	}{
// 		{
// 			name:     "uploading can receive chunks",
// 			state:    UploadStateUploading,
// 			expected: true,
// 		},
// 		{
// 			name:     "staged cannot receive chunks",
// 			state:    UploadStateStaged,
// 			expected: false,
// 		},
// 		{
// 			name:     "committed cannot receive chunks",
// 			state:    UploadStateCommitted,
// 			expected: false,
// 		},
// 		{
// 			name:     "rejected cannot receive chunks",
// 			state:    UploadStateRejected,
// 			expected: false,
// 		},
// 		{
// 			name:     "expired cannot receive chunks",
// 			state:    UploadStateExpired,
// 			expected: false,
// 		},
// 		{
// 			name:     "superseded cannot receive chunks",
// 			state:    UploadStateSuperseded,
// 			expected: false,
// 		},
// 		{
// 			name:     "unknown state cannot receive chunks",
// 			state:    UploadState("UNKNOWN"),
// 			expected: false,
// 		},
// 	}

// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			if got := tt.state.CanReceiveChunks(); got != tt.expected {
// 				t.Fatalf("CanReceiveChunks() = %v, want %v", got, tt.expected)
// 			}
// 		})
// 	}
// }

// func TestCanTransitionUploadState(t *testing.T) {
// 	tests := []struct {
// 		name string
// 		from UploadState
// 		to   UploadState
// 		want bool
// 	}{
// 		// UPLOADING transitions.
// 		{"uploading to staged", UploadStateUploading, UploadStateStaged, true},
// 		{"uploading to rejected", UploadStateUploading, UploadStateRejected, true},
// 		{"uploading to expired", UploadStateUploading, UploadStateExpired, true},
// 		{"uploading to superseded", UploadStateUploading, UploadStateSuperseded, true},
// 		{"uploading to committed is invalid", UploadStateUploading, UploadStateCommitted, false},
// 		{"uploading to uploading is invalid", UploadStateUploading, UploadStateUploading, false},

// 		// STAGED transitions.
// 		{"staged to committed", UploadStateStaged, UploadStateCommitted, true},
// 		{"staged to rejected", UploadStateStaged, UploadStateRejected, true},
// 		{"staged to expired", UploadStateStaged, UploadStateExpired, true},
// 		{"staged to superseded", UploadStateStaged, UploadStateSuperseded, true},
// 		{"staged to uploading is invalid", UploadStateStaged, UploadStateUploading, false},
// 		{"staged to staged is invalid", UploadStateStaged, UploadStateStaged, false},

// 		// Terminal states cannot transition.
// 		{"committed is terminal", UploadStateCommitted, UploadStateUploading, false},
// 		{"rejected is terminal", UploadStateRejected, UploadStateUploading, false},
// 		{"expired is terminal", UploadStateExpired, UploadStateUploading, false},
// 		{"superseded is terminal", UploadStateSuperseded, UploadStateUploading, false},

// 		// Unknown states cannot transition.
// 		{"unknown source state", UploadState("UNKNOWN"), UploadStateUploading, false},
// 		{"unknown destination state", UploadStateUploading, UploadState("UNKNOWN"), false},
// 	}

// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			if got := CanTransitionUploadState(tt.from, tt.to); got != tt.want {
// 				t.Fatalf(
// 					"CanTransitionUploadState(%q, %q) = %v, want %v",
// 					tt.from,
// 					tt.to,
// 					got,
// 					tt.want,
// 				)
// 			}
// 		})
// 	}
// }
