package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	// "io"
	// 	// "strings"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
)

// ---------- helpers ----------

type captureReporter struct {
	mu     sync.Mutex
	issues []reconciliation.Issue
}

func (r *captureReporter) Report(_ context.Context, i reconciliation.Issue) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.issues = append(r.issues, i)
	return nil
}

func (r *captureReporter) all() []reconciliation.Issue {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]reconciliation.Issue(nil), r.issues...)
}

func (r *captureReporter) kindsFor(key string) []reconciliation.IssueKind {
	var kinds []reconciliation.IssueKind
	for _, i := range r.all() {
		if i.ObjectKey == key {
			kinds = append(kinds, i.Kind)
		}
	}
	return kinds
}

func (r *captureReporter) count(key string, kind reconciliation.IssueKind) int {
	n := 0
	for _, k := range r.kindsFor(key) {
		if k == kind {
			n++
		}
	}
	return n
}

func (r *captureReporter) requireNoneFor(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if kinds := r.kindsFor(key); len(kinds) > 0 {
			t.Fatalf("unexpected issues for %s: %v", key, kinds)
		}
	}
}

// requireClean fails on any non-orphan issue, and on orphans of our own keys.
// Orphans of foreign keys are tolerated: the test database is brand new, so
// anything other runs left in the shared bucket looks like an orphan.
func (r *captureReporter) requireClean(t *testing.T, ours map[string]bool) {
	t.Helper()
	for _, i := range r.all() {
		if i.Kind != reconciliation.IssueOrphanObject || ours[i.ObjectKey] {
			t.Fatalf("unexpected issue %s on %s: %s", i.Kind, i.ObjectKey, i.Detail)
		}
	}
}

func reconCfg(deep bool) reconciliation.Config {
	return reconciliation.Config{BatchSize: 50, VerifyContent: deep, OrphanGrace: time.Hour}
}

// reconcile runs one pass over the real database and the real bucket (through
// the harness decorators, so hooks set on them apply).
func (h *Harness) reconcile(ctx context.Context, cfg reconciliation.Config) (*captureReporter, reconciliation.Result, error) {
	rep := &captureReporter{}
	svc, err := reconciliation.New(h.DecoratedRepos.ContentObjects, h.ObjectsDec, rep, cfg)
	if err != nil {
		return rep, reconciliation.Result{}, fmt.Errorf("create reconciler: %w", err)
	}
	res, err := svc.RunOnce(ctx)
	return rep, res, err
}

// ---------- IT-37 ----------

func TestReconciliationReportsNothingWhenDatabaseAndS3Agree(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := []TestFile{
		NewRandomFile(t, "docs/rc-agree-1.bin", 40_003),
		NewRandomFile(t, "docs/rc-agree-2.bin", 50_021),
		NewRandomFile(t, "docs/rc-agree-3.bin", 30_011),
	}
	ours := map[string]bool{}

	step("commit_through_the_real_pipeline", func(t *testing.T) {
		for _, f := range files {
			h.CommitFile(t, ctx, f)
			ours[h.ObjectKey(t, f)] = true
		}
	})

	for _, deep := range []bool{false, true} {
		name := "metadata_run_is_clean"
		if deep {
			name = "deep_run_hashing_every_object_is_clean"
		}
		step(name, func(t *testing.T) {
			rep, res, err := h.reconcile(ctx, reconCfg(deep))
			if err != nil {
				t.Fatalf("reconciliation run: %v", err)
			}
			if res.DatabaseObjectsScanned != len(files) {
				t.Fatalf("database objects scanned = %d, want %d", res.DatabaseObjectsScanned, len(files))
			}
			if res.S3ObjectsScanned < len(files) {
				t.Fatalf("S3 objects scanned = %d, want at least %d", res.S3ObjectsScanned, len(files))
			}
			rep.requireClean(t, ours)
		})
	}
	for _, f := range files {
		h.CleanupObject(t, f)
	}
}

// ---------- IT-38 ----------

func TestReconciliationReportsMissingObject(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/rc-missing.bin", 40_003)
	b := NewRandomFile(t, "docs/rc-present.bin", 40_011)
	var keyA, keyB string

	step("delete_one_object_behind_magnetars_back", func(t *testing.T) {
		h.CommitFile(t, ctx, a)
		h.CommitFile(t, ctx, b)

		keyA, keyB = h.ObjectKey(t, a), h.ObjectKey(t, b)
		if err := h.Objects.Delete(ctx, keyA); err != nil {
			t.Fatalf("delete object: %v", err)
		}
	})

	step("missing_object_is_reported_only_for_the_affected_key", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(false))
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		if got := rep.kindsFor(keyA); len(got) != 1 || got[0] != reconciliation.IssueMissingObject {
			t.Fatalf("issues for the deleted object = %v, want exactly [MISSING_OBJECT]", got)
		}
		rep.requireNoneFor(t, keyB)
	})

	step("reconciliation_only_observes", func(t *testing.T) {
		if _, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, a.SHA[:]); err != nil {
			t.Fatalf("database record was removed or altered: %v", err)
		}
		if _, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, a.Path); err != nil {
			t.Fatalf("logical version was removed or altered: %v", err)
		}
		if _, err := h.Objects.Head(ctx, keyA); !errors.Is(err, s3.ErrObjectNotFound) {
			t.Fatalf("object was recreated by reconciliation: %v", err)
		}
		rep, _, err := h.reconcile(ctx, reconCfg(false)) // stable: reported again, nothing "healed"
		if err != nil {
			t.Fatalf("second run: %v", err)
		}
		if rep.count(keyA, reconciliation.IssueMissingObject) != 1 {
			t.Fatal("second run did not report the missing object again")
		}
	})

}

// ---------- IT-39 ----------

func TestReconciliationReportsSizeMismatch(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/rc-size.bin", 40_003)
	var key string
	var bad []byte

	step("replace_the_object_with_different_sized_content", func(t *testing.T) {
		h.CommitFile(t, ctx, file)
		key = h.ObjectKey(t, file)
		bad = append(bytes.Clone(file.Data), []byte("-trailing-bytes")...)
		sum := sha256.Sum256(bad)
		if _, err := h.Objects.Put(ctx, key, bytes.NewReader(bad), int64(len(bad)), sum[:]); err != nil {
			t.Fatalf("replace object: %v", err)
		}
	})

	step("size_mismatch_is_reported", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(false))
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		if rep.count(key, reconciliation.IssueObjectSizeMismatch) != 1 {
			t.Fatalf("issues = %v, want one OBJECT_SIZE_MISMATCH", rep.kindsFor(key))
		}
	})

	step("nothing_is_repaired", func(t *testing.T) {
		c, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, file.SHA[:])
		if err != nil || c.SizeBytes != int64(len(file.Data)) {
			t.Fatalf("database record = %+v, %v; want the original size %d", c, err, len(file.Data))
		}
		if !bytes.Equal(h.ObjectBytes(t, ctx, key), bad) {
			t.Fatal("reconciliation modified the S3 object")
		}
	})
}

// ---------- IT-40 ----------

func TestReconciliationReportsHashMetadataMismatch(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	file := NewRandomFile(t, "docs/rc-hash.bin", 40_003)
	// h.CleanupObject(t, file)
	var key string

	step("replace_the_object_with_same_sized_different_content", func(t *testing.T) {
		h.CommitFile(t, ctx, file)
		key = h.ObjectKey(t, file)
		bad := bytes.Clone(file.Data)
		bad[100] ^= 0xFF
		sum := sha256.Sum256(bad) // the object honestly carries its own digest
		if _, err := h.Objects.Put(ctx, key, bytes.NewReader(bad), int64(len(bad)), sum[:]); err != nil {
			t.Fatalf("replace object: %v", err)
		}
	})

	step("metadata_mismatch_is_reported_without_a_size_issue", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(false))
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		if rep.count(key, reconciliation.IssueObjectHashMismatch) != 1 {
			t.Fatalf("issues = %v, want one OBJECT_HASH_MISMATCH", rep.kindsFor(key))
		}
		if rep.count(key, reconciliation.IssueObjectSizeMismatch) != 0 {
			t.Fatal("size mismatch reported although sizes agree")
		}
	})
}

// ---------- IT-41 ----------

func TestReconciliationReportsOrphansPerGraceRule(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	control := NewRandomFile(t, "docs/rc-control.bin", 40_003)
	orphan := NewRandomFile(t, "docs/rc-orphan.bin", 20_011) // only its bytes and digest are used
	h.CleanupObject(t, orphan)
	var keyControl, keyOrphan string

	step("commit_a_control_and_plant_an_object_without_a_database_record", func(t *testing.T) {
		h.CommitFile(t, ctx, control)
		keyControl = h.ObjectKey(t, control)

		keyOrphan = h.ObjectKey(t, orphan)
		if _, err := h.Objects.Put(ctx, keyOrphan, bytes.NewReader(orphan.Data), int64(len(orphan.Data)), orphan.SHA[:]); err != nil {
			t.Fatalf("plant orphan: %v", err)
		}
	})

	step("recent_orphan_is_protected_by_the_grace_period", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(false)) // grace 1h
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		rep.requireNoneFor(t, keyOrphan, keyControl)
	})

	step("eligible_orphan_is_reported_and_the_control_is_not", func(t *testing.T) {
		// A negative grace makes every object eligible regardless of clock
		// skew between this host and the object store.
		cfg := reconCfg(false)
		cfg.OrphanGrace = -time.Hour
		rep, _, err := h.reconcile(ctx, cfg)
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		if got := rep.kindsFor(keyOrphan); len(got) != 1 || got[0] != reconciliation.IssueOrphanObject {
			t.Fatalf("issues for the orphan = %v, want exactly [ORPHAN_OBJECT]", got)
		}
		rep.requireNoneFor(t, keyControl)
	})

	step("orphan_is_neither_deleted_nor_adopted", func(t *testing.T) {
		if _, err := h.Objects.Head(ctx, keyOrphan); err != nil {
			t.Fatalf("orphan object was removed: %v", err)
		}
		if _, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, orphan.SHA[:]); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("reconciliation created a database record for the orphan: %v", err)
		}
	})
}

// ---------- IT-42 ----------

func TestS3UnavailabilityIsAnOperationalErrorNotMissingEvidence(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := []TestFile{
		NewRandomFile(t, "docs/rc-outage-1.bin", 40_003),
		NewRandomFile(t, "docs/rc-outage-2.bin", 40_011),
	}
	ours := map[string]bool{}

	step("commit_through_the_real_pipeline", func(t *testing.T) {
		for _, f := range files {
			h.CommitFile(t, ctx, f)
			ours[h.ObjectKey(t, f)] = true
		}
	})

	// outage: the run must fail with the outage error, and must not turn it
	// into evidence that data is missing or inconsistent.
	outage := func(t *testing.T, deep bool) {
		t.Helper()
		rep, _, err := h.reconcile(ctx, reconCfg(deep))
		if !errors.Is(err, errS3Down) {
			t.Fatalf("run error = %v, want it to wrap the outage error", err)
		}
		for _, i := range rep.all() {
			if ours[i.ObjectKey] || i.Kind == reconciliation.IssueMissingObject {
				t.Fatalf("outage misreported as data inconsistency: %s on %s", i.Kind, i.ObjectKey)
			}
		}
	}

	step("head_fails", func(t *testing.T) {
		h.ObjectsDec.HeadFn = func(context.Context, string) (s3.ObjectInfo, error) { return s3.ObjectInfo{}, errS3Down }
		defer func() { h.ObjectsDec.HeadFn = nil }()
		outage(t, false)
	})

	step("content_verification_fails", func(t *testing.T) {
		h.ObjectsDec.VerifyFn = func(context.Context, string, []byte, int64) (bool, error) { return false, errS3Down }
		defer func() { h.ObjectsDec.VerifyFn = nil }()
		outage(t, true)
	})

	step("listing_fails", func(t *testing.T) {
		h.ObjectsDec.ListFn = func(context.Context, string, int32) ([]s3.ObjectInfo, string, error) { return nil, "", errS3Down }
		defer func() { h.ObjectsDec.ListFn = nil }()
		outage(t, false)
	})

	step("after_the_outage_a_run_is_clean", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(true))
		if err != nil {
			t.Fatalf("reconciliation run: %v", err)
		}
		rep.requireClean(t, ours)
	})
}

// ---------- IT-43 ----------

func TestReconciliationInterruptedDuringPaginationCanRestartAndComplete(t *testing.T) {
	const n = 5
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	files := make([]TestFile, n)
	keys := make([]string, n)
	var missingKey string

	pageCfg := func() reconciliation.Config {
		c := reconCfg(false)
		c.BatchSize = 2 // five objects => three pages
		return c
	}

	step("commit_five_objects_and_delete_one", func(t *testing.T) {
		for i := range n {
			files[i] = NewRandomFile(t, fmt.Sprintf("docs/rc-page-%d.bin", i), 20_003+i)
			h.CommitFile(t, ctx, files[i])
			keys[i] = h.ObjectKey(t, files[i])
		}
		missingKey = keys[2]
		if err := h.Objects.Delete(ctx, missingKey); err != nil {
			t.Fatalf("delete object: %v", err)
		}
	})

	step("run_cancelled_during_database_pagination", func(t *testing.T) {
		repo := h.DecoratedRepos.ContentObjects
		real := repo.ContentObjectRepository
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		calls := 0
		repo.ListAfterFn = func(c context.Context, after []byte, limit int) ([]ingestion.ContentObject, error) {
			calls++
			got, err := real.ListAfter(c, after, limit)
			if calls == 2 {
				cancel() // shutdown arrives between pages
			}
			return got, err
		}
		defer func() { repo.ListAfterFn = nil }()

		_, res, err := h.reconcile(runCtx, pageCfg())
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run error = %v, want context.Canceled", err)
		}
		if res.DatabaseObjectsScanned >= n {
			t.Fatalf("scanned %d database objects: the run was not interrupted", res.DatabaseObjectsScanned)
		}
	})

	step("run_failing_during_s3_pagination", func(t *testing.T) {
		pages := 0
		h.ObjectsDec.ListFn = func(c context.Context, token string, limit int32) ([]s3.ObjectInfo, string, error) {
			pages++
			if pages == 2 {
				return nil, "", errInjected
			}
			return h.Objects.List(c, token, limit)
		}
		defer func() { h.ObjectsDec.ListFn = nil }()

		_, res, err := h.reconcile(ctx, pageCfg())
		if !errors.Is(err, errInjected) {
			t.Fatalf("run error = %v, want it to wrap the injected failure", err)
		}
		if res.DatabaseObjectsScanned != n || res.S3ObjectsScanned < 1 {
			t.Fatalf("scanned db=%d s3=%d; the database phase should have completed and S3 started",
				res.DatabaseObjectsScanned, res.S3ObjectsScanned)
		}
	})

	step("fresh_run_starts_over_completes_and_reports_the_same_truth", func(t *testing.T) {
		rep, res, err := h.reconcile(ctx, pageCfg())
		if err != nil {
			t.Fatalf("fresh run: %v", err)
		}
		if res.DatabaseObjectsScanned != n || res.S3ObjectsScanned < n-1 {
			t.Fatalf("scanned db=%d s3=%d, want db=%d s3>=%d", res.DatabaseObjectsScanned, res.S3ObjectsScanned, n, n-1)
		}
		if rep.count(missingKey, reconciliation.IssueMissingObject) != 1 {
			t.Fatalf("issues for the deleted object = %v, want one MISSING_OBJECT", rep.kindsFor(missingKey))
		}
		for _, k := range keys {
			if k != missingKey {
				rep.requireNoneFor(t, k)
			}
		}
	})
}

// ---------- IT-44 ----------

func TestReconciliationDetectsContentCorruptionOnlyWithVerifyContent(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	step := stepper(t)
	a := NewRandomFile(t, "docs/rc-corrupt.bin", 40_003)
	b := NewRandomFile(t, "docs/rc-intact.bin", 40_011)
	var keyA, keyB string
	var bad []byte

	step("corrupt_a_keeping_matching_metadata", func(t *testing.T) {
		h.CommitFile(t, ctx, a)
		h.CommitFile(t, ctx, b)
		keyA, keyB = h.ObjectKey(t, a), h.ObjectKey(t, b)
		bad = h.PlantCorruptKeepingMetadata(t, ctx, a)
	})

	step("metadata_only_run_cannot_see_the_corruption", func(t *testing.T) {
		rep, _, err := h.reconcile(ctx, reconCfg(false))
		if err != nil {
			t.Fatalf("metadata run: %v", err)
		}
		rep.requireNoneFor(t, keyA, keyB) // matching metadata proves nothing about the bytes
	})

	step("deep_run_reports_the_corruption_and_keeps_scanning", func(t *testing.T) {
		rep, res, err := h.reconcile(ctx, reconCfg(true))
		if err != nil {
			t.Fatalf("deep run aborted instead of reporting the corruption: %v", err)
		}
		if rep.count(keyA, reconciliation.IssueObjectHashMismatch) != 1 {
			t.Fatalf("issues for the corrupted object = %v, want one OBJECT_HASH_MISMATCH", rep.kindsFor(keyA))
		}
		rep.requireNoneFor(t, keyB)
		if res.DatabaseObjectsScanned != 2 {
			t.Fatalf("database objects scanned = %d, want 2: one bad object must not blind the run", res.DatabaseObjectsScanned)
		}
	})

	step("detection_is_observational", func(t *testing.T) {
		if !bytes.Equal(h.ObjectBytes(t, ctx, keyA), bad) {
			t.Fatal("reconciliation modified the corrupted object")
		}
		if _, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, a.SHA[:]); err != nil {
			t.Fatalf("database record altered: %v", err)
		}
	})
}
