package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"strings"
	"testing"
	"time"
	// "github.com/ashrixlabs/magnetar/internal/storage"
)

// export MAGNETAR_TEST_S3_ENDPOINT="http://localhost:9000"
// export MAGNETAR_TEST_S3_BUCKET="magnetar-content"
// export MAGNETAR_TEST_S3_ACCESS_KEY="admin"
// export MAGNETAR_TEST_S3_SECRET_KEY="password123"

func TestStoreIntegration(t *testing.T) {
	endpoint := os.Getenv("MAGNETAR_TEST_S3_ENDPOINT")
	bucket := os.Getenv("MAGNETAR_TEST_S3_BUCKET")
	accessKey := os.Getenv("MAGNETAR_TEST_S3_ACCESS_KEY")
	secretKey := os.Getenv("MAGNETAR_TEST_S3_SECRET_KEY")

	if endpoint == "" || bucket == "" ||
		accessKey == "" || secretKey == "" {
		t.Skip("S3 integration environment variables are not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client, err := NewClient(ctx, Config{
		Endpoint:             endpoint,
		Bucket:               bucket,
		Region:               "us-east-1",
		AccessKeyID:          accessKey,
		SecretAccessKey:      secretKey,
		UsePathStyle:         true,
		MultipartPartSize:    5 * 1024 * 1024,
		MultipartConcurrency: 1,
	})
	if err != nil {
		t.Fatalf("create S3 client: %v", err)
	}

	if err := client.CheckBucket(ctx); err != nil {
		t.Fatalf("check bucket: %v", err)
	}

	store, err := NewStore(client)
	if err != nil {
		t.Fatalf("create object store: %v", err)
	}

	body := bytes.Repeat([]byte("magnetar-object-storage-test"), 100)
	digest := sha256.Sum256(body)
	digestHex := hex.EncodeToString(digest[:])

	key, err := ObjectKey(digest[:])
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = store.Delete(context.Background(), key)
	})

	info, err := store.Put(ctx, key, bytes.NewReader(body), int64(len(body)), digest[:])
	if err != nil {
		t.Fatalf("put object: %v", err)
	}

	if info.Size != int64(len(body)) {
		t.Fatalf("expected size %d, got %d", len(body), info.Size)
	}

	if info.SHA256 != digestHex {
		t.Fatalf("expected SHA256 %s, got %s", digestHex, info.SHA256)
	}

	head, err := store.Head(ctx, key)
	if err != nil {
		t.Fatalf("head object: %v", err)
	}

	if head.Size != int64(len(body)) {
		t.Fatalf("unexpected head size: %d", head.Size)
	}

	reader, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("get object: %v", err)
	}
	defer reader.Close()

	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}

	if !bytes.Equal(got, body) {
		t.Fatal("downloaded object does not match uploaded content")
	}

	if err := store.Delete(ctx, key); err != nil {
		t.Fatalf("delete object: %v", err)
	}

	_, err = store.Head(ctx, key)
	if err == nil {
		t.Fatal("expected missing object after deletion")
	}

	t.Log("S3 object storage integration test passed")
}


func TestStoreVerifyRejectsInvalidInput(t *testing.T) {
	store := &Store{}
	validHash := make([]byte, sha256.Size)

	tests := []struct {
		name    string
		ctx     context.Context
		key     string
		hash    []byte
		size    int64
		wantErr string
	}{
		{
			name:    "nil context",
			key:     "objects/key",
			hash:    validHash,
			size:    1,
			wantErr: "context cannot be nil",
		},
		{
			name:    "empty key",
			ctx:     context.Background(),
			hash:    validHash,
			size:    1,
			wantErr: "object key is required",
		},
		{
			name:    "negative size",
			ctx:     context.Background(),
			key:     "objects/key",
			hash:    validHash,
			size:    -1,
			wantErr: "object size cannot be negative",
		},
		{
			name:    "invalid digest",
			ctx:     context.Background(),
			key:     "objects/key",
			hash:    []byte{1, 2, 3},
			size:    1,
			wantErr: "invalid SHA-256",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := store.Verify(tt.ctx, tt.key, tt.hash, tt.size)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Verify error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}
