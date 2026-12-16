package uploadcommit

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		name          string
		err           error
		wantCode      string
		wantPermanent bool
	}{
		{"hash mismatch", permanentError(CodeStagingHashMismatch, errors.New("x")), CodeStagingHashMismatch, true},
		{"wrapped permanent", fmt.Errorf("outer: %w", permanentError(CodeStagingMissing, errors.New("x"))), CodeStagingMissing, true},
		{"promotion conflict", fmt.Errorf("commit: %w", ingestion.ErrPromotionConflict), CodePromotionConflict, true},
		{"size conflict", ingestion.ErrContentObjectSizeConflict, CodePromotionConflict, true},
		{"generic error is transient", errors.New("s3 timeout"), CodePromotionFailed, false},
		{"staging missing sentinel alone is transient until wrapped", staging.ErrStagingFileMissing, CodePromotionFailed, false},
		{"existing object integrity conflict", fmt.Errorf("verify existing object: %w", s3.ErrObjectIntegrityConflict), CodeObjectIntegrityConflict, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, permanent := classify(tc.err)
			if code != tc.wantCode || permanent != tc.wantPermanent {
				t.Fatalf("classify = (%q, %v), want (%q, %v)", code, permanent, tc.wantCode, tc.wantPermanent)
			}
		})
	}
}

func TestFailureBackoffGrowsAndCaps(t *testing.T) {
	s := &UploadCommitService{config: SchedulerConfig{
		FailureBackoffBase: time.Second,
		FailureBackoffMax:  8 * time.Second,
	}}

	within := func(got, nominal time.Duration) bool {
		lo := nominal - nominal/5
		hi := nominal + nominal/5
		return got >= lo && got <= hi
	}

	for retry, nominal := range []time.Duration{1, 2, 4, 8, 8, 8} {
		nominal *= time.Second
		for i := 0; i < 50; i++ { // jitter is random: sample repeatedly
			if got := s.failureBackoff(retry); !within(got, nominal) {
				t.Fatalf("retry %d: backoff %v outside +/-20%% of %v", retry, got, nominal)
			}
		}
	}
}

func TestTruncateRunes(t *testing.T) {
	long := strings.Repeat("é", 2000)
	got := truncateRunes(long, 1024)
	if len([]rune(got)) != 1024 {
		t.Fatalf("rune length = %d, want 1024", len([]rune(got)))
	}
	if truncateRunes("short", 1024) != "short" {
		t.Fatal("short strings must be unchanged")
	}
	if got := truncateRunes("bad\xffbyte", 100); strings.ContainsRune(got, '\xff') {
		t.Fatal("invalid UTF-8 must be replaced")
	}
}
