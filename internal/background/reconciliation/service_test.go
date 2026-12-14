package reconciliation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
)

var errObjectStorePermission = errors.New("access denied")

type memoryContentRepository struct {
	objects       []ingestion.ContentObject
	byDigest      map[string]ingestion.ContentObject
	listCursors   [][]byte
	returned      [][]byte
	lookupDigests [][]byte
	listErr       error
	lookupErr     error
	listCalled    chan struct{}
	listHook      func()
}

func newMemoryContentRepository(objects ...ingestion.ContentObject) *memoryContentRepository {
	repo := &memoryContentRepository{
		objects:  append([]ingestion.ContentObject(nil), objects...),
		byDigest: make(map[string]ingestion.ContentObject, len(objects)),
	}
	for _, object := range objects {
		repo.byDigest[string(object.ContentSha256)] = object
	}
	return repo
}

func (r *memoryContentRepository) GetBySHA256(
	ctx context.Context,
	digest []byte,
) (ingestion.ContentObject, error) {
	if err := ctx.Err(); err != nil {
		return ingestion.ContentObject{}, err
	}
	r.lookupDigests = append(r.lookupDigests, append([]byte(nil), digest...))
	if r.lookupErr != nil {
		return ingestion.ContentObject{}, r.lookupErr
	}
	object, ok := r.byDigest[string(digest)]
	if !ok {
		return ingestion.ContentObject{}, repository.ErrNotFound
	}
	return object, nil
}

func (r *memoryContentRepository) ListAfter(
	ctx context.Context,
	after []byte,
	limit int,
) ([]ingestion.ContentObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.listCursors = append(r.listCursors, append([]byte(nil), after...))
	if r.listCalled != nil {
		select {
		case r.listCalled <- struct{}{}:
		default:
		}
	}
	if r.listErr != nil {
		return nil, r.listErr
	}

	objects := append([]ingestion.ContentObject(nil), r.objects...)
	sort.Slice(objects, func(i, j int) bool {
		return bytes.Compare(objects[i].ContentSha256, objects[j].ContentSha256) < 0
	})

	page := make([]ingestion.ContentObject, 0, limit)
	for _, object := range objects {
		if bytes.Compare(object.ContentSha256, after) <= 0 {
			continue
		}
		page = append(page, object)
		r.returned = append(r.returned, append([]byte(nil), object.ContentSha256...))
		if len(page) == limit {
			break
		}
	}
	if r.listHook != nil {
		r.listHook()
	}
	return page, nil
}

type memoryObjectStore struct {
	objects       []s3.ObjectInfo
	heads         map[string]s3.ObjectInfo
	headErrors    map[string]error
	verifyResults map[string]bool
	verifyErrors  map[string]error
	listTokens    []string
	listLimits    []int32
	headCalls     []string
	verifyCalls   []string
	listCalled    chan struct{}
}

func newMemoryObjectStore(objects ...s3.ObjectInfo) *memoryObjectStore {
	store := &memoryObjectStore{
		objects:       append([]s3.ObjectInfo(nil), objects...),
		heads:         make(map[string]s3.ObjectInfo, len(objects)),
		headErrors:    make(map[string]error),
		verifyResults: make(map[string]bool),
		verifyErrors:  make(map[string]error),
	}
	for _, object := range objects {
		store.heads[object.Key] = object
		store.verifyResults[object.Key] = true
	}
	return store
}

func (s *memoryObjectStore) Head(ctx context.Context, key string) (s3.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return s3.ObjectInfo{}, err
	}
	s.headCalls = append(s.headCalls, key)
	if err := s.headErrors[key]; err != nil {
		return s3.ObjectInfo{}, err
	}
	object, ok := s.heads[key]
	if !ok {
		return s3.ObjectInfo{}, fmt.Errorf("%w: %s", s3.ErrObjectNotFound, key)
	}
	return object, nil
}

func (s *memoryObjectStore) Verify(
	ctx context.Context,
	key string,
	_ []byte,
	_ int64,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.verifyCalls = append(s.verifyCalls, key)
	if err := s.verifyErrors[key]; err != nil {
		return false, err
	}
	return s.verifyResults[key], nil
}

func (s *memoryObjectStore) List(
	ctx context.Context,
	token string,
	limit int32,
) ([]s3.ObjectInfo, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	s.listTokens = append(s.listTokens, token)
	s.listLimits = append(s.listLimits, limit)
	if s.listCalled != nil {
		select {
		case s.listCalled <- struct{}{}:
		default:
		}
	}

	objects := append([]s3.ObjectInfo(nil), s.objects...)
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	start := 0
	if token != "" {
		var err error
		start, err = strconv.Atoi(token)
		if err != nil || start < 0 || start > len(objects) {
			return nil, "", fmt.Errorf("invalid continuation token %q", token)
		}
	}
	end := min(start+int(limit), len(objects))
	next := ""
	if end < len(objects) {
		next = strconv.Itoa(end)
	}
	return objects[start:end], next, nil
}

type recordingReporter struct {
	issues []Issue
}

func (r *recordingReporter) Report(ctx context.Context, issue Issue) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.issues = append(r.issues, issue)
	return nil
}

type reconciliationFixture struct {
	service  *Service
	repo     *memoryContentRepository
	objects  *memoryObjectStore
	reporter *recordingReporter
	now      time.Time
}

func newReconciliationFixture(
	t *testing.T,
	batchSize int,
	verifyContent bool,
	orphanGrace time.Duration,
	repo *memoryContentRepository,
	objects *memoryObjectStore,
) *reconciliationFixture {
	t.Helper()

	reporter := &recordingReporter{}
	service, err := New(repo, objects, reporter, Config{
		BatchSize:     batchSize,
		VerifyContent: verifyContent,
		OrphanGrace:   orphanGrace,
	})
	if err != nil {
		t.Fatalf("create reconciliation service: %v", err)
	}
	now := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	service.now = func() time.Time { return now }

	return &reconciliationFixture{
		service:  service,
		repo:     repo,
		objects:  objects,
		reporter: reporter,
		now:      now,
	}
}

func contentObject(t *testing.T, name string) (ingestion.ContentObject, s3.ObjectInfo) {
	t.Helper()

	content := []byte(name)
	digest := sha256.Sum256(content)
	key, err := s3.ObjectKey(digest[:])
	if err != nil {
		t.Fatalf("create object key: %v", err)
	}
	return ingestion.ContentObject{
		ContentSha256: digest[:],
		SizeBytes:     int64(len(content)),
		ObjectKey:     key,
	}, s3.ObjectInfo{
		Key:          key,
		Size:         int64(len(content)),
		SHA256:       hex.EncodeToString(digest[:]),
		LastModified: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	}
}

func TestRunOnceReportsDatabaseObjectDiscrepancies(t *testing.T) {
	tests := []struct {
		name        string
		headPresent bool
		configure   func(*testing.T, *ingestion.ContentObject, s3.ObjectInfo, *memoryObjectStore)
		wantKind    IssueKind
		wantErr     error
		wantHead    bool
		verifyBytes bool
	}{
		{
			name: "missing object",
			configure: func(_ *testing.T, _ *ingestion.ContentObject, _ s3.ObjectInfo, _ *memoryObjectStore) {
			},
			wantKind: IssueMissingObject,
			wantHead: true,
		},
		{
			name:        "matching object",
			headPresent: true,
			configure: func(_ *testing.T, _ *ingestion.ContentObject, _ s3.ObjectInfo, _ *memoryObjectStore) {
			},
			wantHead: true,
		},
		{
			name:        "size mismatch",
			headPresent: true,
			configure: func(_ *testing.T, object *ingestion.ContentObject, info s3.ObjectInfo, store *memoryObjectStore) {
				info.Size++
				store.heads[object.ObjectKey] = info
			},
			wantKind: IssueObjectSizeMismatch,
			wantHead: true,
		},
		{
			name:        "metadata hash mismatch",
			headPresent: true,
			configure: func(_ *testing.T, object *ingestion.ContentObject, info s3.ObjectInfo, store *memoryObjectStore) {
				info.SHA256 = "incorrect"
				store.heads[object.ObjectKey] = info
			},
			wantKind: IssueObjectHashMismatch,
			wantHead: true,
		},
		{
			name: "invalid database key",
			configure: func(_ *testing.T, object *ingestion.ContentObject, _ s3.ObjectInfo, _ *memoryObjectStore) {
				object.ObjectKey = "invalid/object/key"
			},
			wantKind: IssueInvalidObjectKey,
		},
		{
			name:        "database key digest mismatch",
			headPresent: true,
			configure: func(t *testing.T, object *ingestion.ContentObject, _ s3.ObjectInfo, store *memoryObjectStore) {
				otherHash := sha256.Sum256([]byte("different key digest"))
				otherKey, err := s3.ObjectKey(otherHash[:])
				if err != nil {
					t.Fatal(err)
				}
				object.ObjectKey = otherKey
				store.heads[otherKey] = s3.ObjectInfo{
					Key:    otherKey,
					Size:   object.SizeBytes,
					SHA256: hex.EncodeToString(object.ContentSha256),
				}
			},
			wantKind: IssueObjectKeyMismatch,
			wantHead: true,
		},
		{
			name:        "head timeout",
			headPresent: true,
			configure: func(_ *testing.T, object *ingestion.ContentObject, _ s3.ObjectInfo, store *memoryObjectStore) {
				store.headErrors[object.ObjectKey] = context.DeadlineExceeded
			},
			wantErr:  context.DeadlineExceeded,
			wantHead: true,
		},
		{
			name:        "head permission error",
			headPresent: true,
			configure: func(_ *testing.T, object *ingestion.ContentObject, _ s3.ObjectInfo, store *memoryObjectStore) {
				store.headErrors[object.ObjectKey] = errObjectStorePermission
			},
			wantErr:  errObjectStorePermission,
			wantHead: true,
		},
		{
			name:        "deep content mismatch",
			verifyBytes: true,
			headPresent: true,
			configure: func(_ *testing.T, object *ingestion.ContentObject, _ s3.ObjectInfo, store *memoryObjectStore) {
				store.verifyResults[object.ObjectKey] = false
			},
			wantKind: IssueObjectHashMismatch,
			wantHead: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			object, info := contentObject(t, test.name)
			store := newMemoryObjectStore()
			if test.headPresent {
				store.heads[object.ObjectKey] = info
			}
			if test.configure != nil {
				test.configure(t, &object, info, store)
			}
			repo := newMemoryContentRepository(object)

			fixture := newReconciliationFixture(t, 10, test.verifyBytes, 24*time.Hour, repo, store)
			result, err := fixture.service.RunOnce(context.Background())
			if test.wantErr != nil {
				if !errors.Is(err, test.wantErr) {
					t.Fatalf("RunOnce error = %v, want %v", err, test.wantErr)
				}
			} else if err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if test.wantKind == "" {
				if result.IssuesFound != 0 || len(fixture.reporter.issues) != 0 {
					t.Fatalf("reported issues = %+v, want none", fixture.reporter.issues)
				}
			} else if len(fixture.reporter.issues) != 1 || fixture.reporter.issues[0].Kind != test.wantKind {
				t.Fatalf("reported issues = %+v, want one %s issue", fixture.reporter.issues, test.wantKind)
			}
			if (len(store.headCalls) != 0) != test.wantHead {
				t.Fatalf("HEAD calls = %v, want HEAD called = %t", store.headCalls, test.wantHead)
			}
		})
	}
}

func TestRunOnceFindsOrphansOnlyAfterGracePeriod(t *testing.T) {
	_, info := contentObject(t, "orphan")
	info.LastModified = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		modified time.Time
		want     int
	}{
		{name: "past grace", modified: info.LastModified, want: 1},
		{name: "recent", modified: time.Date(2026, 12, 14, 17, 30, 0, 0, time.UTC)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := info
			candidate.LastModified = test.modified
			repo := newMemoryContentRepository()
			store := newMemoryObjectStore(candidate)
			fixture := newReconciliationFixture(t, 10, false, time.Hour, repo, store)

			result, err := fixture.service.RunOnce(context.Background())
			if err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if result.IssuesFound != test.want || len(fixture.reporter.issues) != test.want {
				t.Fatalf("issues found = %d (%+v), want %d", result.IssuesFound, fixture.reporter.issues, test.want)
			}
			if test.want == 1 && fixture.reporter.issues[0].Kind != IssueOrphanObject {
				t.Fatalf("issue kind = %s, want %s", fixture.reporter.issues[0].Kind, IssueOrphanObject)
			}
		})
	}
}

func TestRunOnceDatabasePaginationVisitsEveryObjectOnce(t *testing.T) {
	var contentObjects []ingestion.ContentObject
	store := newMemoryObjectStore()
	for i := 0; i < 5; i++ {
		object, info := contentObject(t, fmt.Sprintf("database-page-%d", i))
		contentObjects = append(contentObjects, object)
		store.heads[object.ObjectKey] = info
	}
	repo := newMemoryContentRepository(contentObjects...)
	fixture := newReconciliationFixture(t, 2, false, time.Hour, repo, store)

	result, err := fixture.service.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if result.DatabaseObjectsScanned != 5 {
		t.Fatalf("database objects scanned = %d, want 5", result.DatabaseObjectsScanned)
	}
	if len(repo.listCursors) != 3 {
		t.Fatalf("database page count = %d, want 3", len(repo.listCursors))
	}
	seen := make(map[string]struct{}, 5)
	for _, digest := range repo.returned {
		key := string(digest)
		if _, ok := seen[key]; ok {
			t.Fatalf("database object %x appeared more than once", digest)
		}
		seen[key] = struct{}{}
	}
	if len(seen) != 5 {
		t.Fatalf("database objects returned = %d, want 5", len(seen))
	}
	if len(store.headCalls) != 5 {
		t.Fatalf("HEAD calls = %d, want each DB object checked once", len(store.headCalls))
	}
}

func TestRunOnceS3PaginationVisitsEveryObjectOnce(t *testing.T) {
	var contentObjects []ingestion.ContentObject
	var s3Objects []s3.ObjectInfo
	for i := 0; i < 5; i++ {
		object, info := contentObject(t, fmt.Sprintf("s3-page-%d", i))
		contentObjects = append(contentObjects, object)
		s3Objects = append(s3Objects, info)
	}
	repo := newMemoryContentRepository(contentObjects...)
	store := newMemoryObjectStore(s3Objects...)
	fixture := newReconciliationFixture(t, 2, false, time.Hour, repo, store)

	result, err := fixture.service.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if result.S3ObjectsScanned != 5 {
		t.Fatalf("S3 objects scanned = %d, want 5", result.S3ObjectsScanned)
	}
	if len(store.listTokens) != 3 {
		t.Fatalf("S3 page count = %d, want 3", len(store.listTokens))
	}
	if want := []string{"", "2", "4"}; !equalStrings(store.listTokens, want) {
		t.Fatalf("S3 continuation tokens = %v, want %v", store.listTokens, want)
	}
	if len(repo.lookupDigests) != 5 {
		t.Fatalf("S3 object DB lookups = %d, want 5", len(repo.lookupDigests))
	}
	seen := make(map[string]struct{}, len(repo.lookupDigests))
	for _, digest := range repo.lookupDigests {
		key := string(digest)
		if _, duplicate := seen[key]; duplicate {
			t.Fatalf("S3 object digest %x was looked up more than once", digest)
		}
		seen[key] = struct{}{}
	}
	if len(seen) != len(contentObjects) {
		t.Fatalf("unique S3 objects looked up = %d, want %d", len(seen), len(contentObjects))
	}
}

func TestRunOnceWithMatchingDatabaseAndS3ObjectsFindsNoIssues(t *testing.T) {
	object, info := contentObject(t, "matching object")
	fixture := newReconciliationFixture(
		t,
		10,
		false,
		time.Hour,
		newMemoryContentRepository(object),
		newMemoryObjectStore(info),
	)

	result, err := fixture.service.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if result.IssuesFound != 0 || len(fixture.reporter.issues) != 0 {
		t.Fatalf("reported issues = %+v, want none", fixture.reporter.issues)
	}
}

func TestRunOnceCancellationStopsBeforeScanning(t *testing.T) {
	object, _ := contentObject(t, "cancelled")
	repo := newMemoryContentRepository(object)
	store := newMemoryObjectStore()
	fixture := newReconciliationFixture(t, 2, false, time.Hour, repo, store)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := fixture.service.RunOnce(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce error = %v, want context.Canceled", err)
	}
	if len(repo.listCursors) != 0 || len(store.listTokens) != 0 {
		t.Fatalf("scanned after cancellation: DB cursors=%v S3 tokens=%v", repo.listCursors, store.listTokens)
	}
}

func TestRunOnceCancellationDuringDatabaseScanStopsSafely(t *testing.T) {
	object, info := contentObject(t, "cancel during database scan")
	repo := newMemoryContentRepository(object)
	store := newMemoryObjectStore(info)
	fixture := newReconciliationFixture(t, 2, false, time.Hour, repo, store)
	ctx, cancel := context.WithCancel(context.Background())
	repo.listHook = cancel

	if _, err := fixture.service.RunOnce(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce error = %v, want context.Canceled", err)
	}
	if len(store.headCalls) != 0 || len(store.listTokens) != 0 {
		t.Fatalf("continued work after cancellation: HEAD calls=%v S3 tokens=%v", store.headCalls, store.listTokens)
	}
}

func TestRunOnceTwiceDoesNotMutateRepositoryOrObjects(t *testing.T) {
	object, _ := contentObject(t, "missing twice")
	repo := newMemoryContentRepository(object)
	store := newMemoryObjectStore()
	fixture := newReconciliationFixture(t, 2, false, time.Hour, repo, store)
	before := append([]ingestion.ContentObject(nil), repo.objects...)
	storeBefore := append([]s3.ObjectInfo(nil), store.objects...)

	for run := 0; run < 2; run++ {
		if _, err := fixture.service.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce %d: %v", run+1, err)
		}
	}
	if len(fixture.reporter.issues) != 2 || fixture.reporter.issues[0].Kind != IssueMissingObject {
		t.Fatalf("issues after repeated scan = %+v, want the same missing-object report twice", fixture.reporter.issues)
	}
	if !equalContentObjects(repo.objects, before) || !equalS3Objects(store.objects, storeBefore) {
		t.Fatal("reconciliation mutated database or S3 object listings")
	}
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func equalContentObjects(left, right []ingestion.ContentObject) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !bytes.Equal(left[i].ContentSha256, right[i].ContentSha256) ||
			left[i].SizeBytes != right[i].SizeBytes ||
			left[i].ObjectKey != right[i].ObjectKey {
			return false
		}
	}
	return true
}

func equalS3Objects(left, right []s3.ObjectInfo) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}
