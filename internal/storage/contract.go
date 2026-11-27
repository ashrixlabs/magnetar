package storage

import (
	"context"
	"errors"
	"io"
	"time"
)

type ObjectInfo struct {
	Key          string
	Size         int64
	SHA256       string
	LastModified time.Time
	ETag         string
}

type PutOptions struct {
	Size   int64
	SHA256 string
}

var ErrObjectNotFound = errors.New("object not found")

type Store interface {
	Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectInfo, error)
	Head(ctx context.Context, key string) (ObjectInfo, error)
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
}


