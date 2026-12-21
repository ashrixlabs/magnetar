package testutil

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/storage/s3"
)

// ObjectStore owns a real *s3.Store backed by an external S3-compatible
type ObjectStore struct {
	Store  *s3.Store
	Bucket string
	Config s3.Config

	server *httptest.Server

	mu         sync.Mutex
	seededKeys []string
}

// NewObjectStore constructs a real *s3.Store for tests. If MAGNETAR_TEST_S3_*
// environment variables are configured, it connects to that store and deletes
// objects seeded by the test during cleanup; otherwise skip.
func NewObjectStore(t testing.TB) *ObjectStore {
	t.Helper()

	endpoint := os.Getenv("MAGNETAR_TEST_S3_ENDPOINT")
	bucket := os.Getenv("MAGNETAR_TEST_S3_BUCKET")
	accessKey := os.Getenv("MAGNETAR_TEST_S3_ACCESS_KEY")
	secretKey := os.Getenv("MAGNETAR_TEST_S3_SECRET_KEY")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var fixture *ObjectStore
	var cfg s3.Config

	if endpoint != "" && bucket != "" && accessKey != "" && secretKey != "" {
		fixture = &ObjectStore{
			Bucket: bucket,
		}
		cfg = s3.Config{
			Endpoint:             endpoint,
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKeyID:          accessKey,
			SecretAccessKey:      secretKey,
			UsePathStyle:         true,
			MultipartPartSize:    5 * 1024 * 1024,
			MultipartConcurrency: 1,
		}
	} else {
		t.Skip("MAGNETAR_TEST_S3_ENDPOINT, MAGNETAR_TEST_S3_BUCKET, MAGNETAR_TEST_S3_ACCESS_KEY, and MAGNETAR_TEST_S3_SECRET_KEY must be configured")
	}

	client, err := s3.NewClient(ctx, cfg)
	if err != nil {
		fixture.Close()
		t.Fatalf("create test S3 client: %v", err)
	}

	if err := client.CheckBucket(ctx); err != nil {
		fixture.Close()
		t.Fatalf("check test S3 bucket: %v", err)
	}

	store, err := s3.NewStore(client)
	if err != nil {
		fixture.Close()
		t.Fatalf("create test S3 store: %v", err)
	}

	fixture.Store = store
	fixture.Config = cfg

	t.Cleanup(func() {
		fixture.cleanupSeeded(t)
		fixture.Close()
	})

	return fixture
}

// Close shuts down the in-process S3 test server if one was started.
func (o *ObjectStore) Close() {
	if o == nil || o.server == nil {
		return
	}
	o.server.Close()
	o.server = nil
}

// Decorator wraps the real *s3.Store in an ObjectStoreDecorator for error injection.
func (o *ObjectStore) Decorator() *ObjectStoreDecorator {
	return &ObjectStoreDecorator{
		store: o.Store,
	}
}

// SeedObject uploads data to key through the real Store and schedules deletion
// during test cleanup.
func (o *ObjectStore) SeedObject(t testing.TB, key string, data []byte) s3.ObjectInfo {
	t.Helper()

	sum := sha256.Sum256(data)
	info, err := o.Store.Put(context.Background(), key, bytes.NewReader(data), int64(len(data)), sum[:])
	if err != nil {
		t.Fatalf("seed object %q: %v", key, err)
	}

	o.trackKey(key)
	return info
}

// CorruptObject replaces the stored bytes for key with corruptData while
// bypassing digest verification when backed by the in-process S3 server (or
// uploading corruptData with its own metadata hash when using external S3),
// enabling integrity-mismatch tests.
func (o *ObjectStore) CorruptObject(t testing.TB, key string, corruptData []byte) {
	t.Helper()

	sum := sha256.Sum256(corruptData)
	if _, err := o.Store.Put(context.Background(), key, bytes.NewReader(corruptData), int64(len(corruptData)), sum[:]); err != nil {
		t.Fatalf("corrupt object %q: %v", key, err)
	}
	o.trackKey(key)
}

func (o *ObjectStore) trackKey(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seededKeys = append(o.seededKeys, key)
}

func (o *ObjectStore) cleanupSeeded(t testing.TB) {
	t.Helper()

	if o == nil || o.Store == nil || o.server != nil {
		return
	}

	o.mu.Lock()
	keys := append([]string(nil), o.seededKeys...)
	o.seededKeys = nil
	o.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, k := range keys {
		if err := o.Store.Delete(ctx, k); err != nil {
			t.Errorf("cleanup S3 object %q: %v", k, err)
		}
	}
}

// ObjectStoreDecorator wraps an ObjectStoreAPI (such as *s3.Store) and lets
// tests inject failures on any operation while delegating everything else.
type ObjectStoreDecorator struct {
	store *s3.Store

	PutFn          func(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error)
	HeadFn         func(ctx context.Context, key string) (s3.ObjectInfo, error)
	GetFn          func(ctx context.Context, key string) (io.ReadCloser, error)
	GetSignedURLFn func(ctx context.Context, key string, ttl time.Duration) (string, error)
	DeleteFn       func(ctx context.Context, key string) error
	VerifyFn       func(ctx context.Context, objectKey string, expectedSHA256 []byte, expectedSize int64) (bool, error)
	ListFn         func(ctx context.Context, continuationToken string, limit int32) ([]s3.ObjectInfo, string, error)
}

func (d *ObjectStoreDecorator) Put(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error) {
	if d.PutFn != nil {
		return d.PutFn(ctx, key, body, size, hash)
	}
	return d.store.Put(ctx, key, body, size, hash)
}

func (d *ObjectStoreDecorator) Head(ctx context.Context, key string) (s3.ObjectInfo, error) {
	if d.HeadFn != nil {
		return d.HeadFn(ctx, key)
	}
	return d.store.Head(ctx, key)
}

func (d *ObjectStoreDecorator) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if d.GetFn != nil {
		return d.GetFn(ctx, key)
	}
	return d.store.Get(ctx, key)
}

func (d *ObjectStoreDecorator) GetSignedURL(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if d.GetSignedURLFn != nil {
		return d.GetSignedURLFn(ctx, key, ttl)
	}
	return d.store.GetSignedURL(ctx, key, ttl)
}

func (d *ObjectStoreDecorator) Delete(ctx context.Context, key string) error {
	if d.DeleteFn != nil {
		return d.DeleteFn(ctx, key)
	}
	return d.store.Delete(ctx, key)
}

func (d *ObjectStoreDecorator) Verify(ctx context.Context, objectKey string, expectedSHA256 []byte, expectedSize int64) (bool, error) {
	if d.VerifyFn != nil {
		return d.VerifyFn(ctx, objectKey, expectedSHA256, expectedSize)
	}
	return d.store.Verify(ctx, objectKey, expectedSHA256, expectedSize)
}

func (d *ObjectStoreDecorator) List(ctx context.Context, continuationToken string, limit int32) ([]s3.ObjectInfo, string, error) {
	if d.ListFn != nil {
		return d.ListFn(ctx, continuationToken, limit)
	}
	return d.store.List(ctx, continuationToken, limit)
}
