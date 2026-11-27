package s3

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	s3client "github.com/aws/aws-sdk-go-v2/service/s3"
)

type Store struct {
	client *Client
}

func NewStore(client *Client) (*Store, error) {
	if client == nil || client.API == nil {
		return nil, errors.New("S3 client is required")
	}

	if client.Bucket == "" {
		return nil, errors.New("S3 bucket is required")
	}

	return &Store{client: client}, nil
}

func (s *Store) Put(ctx context.Context, key string, body io.Reader, opts storage.PutOptions) (storage.ObjectInfo, error) {
	if ctx == nil {
		return storage.ObjectInfo{}, errors.New("context cannot be nil")
	}
	if key == "" {
		return storage.ObjectInfo{}, errors.New("object key is required")
	}
	if body == nil {
		return storage.ObjectInfo{}, errors.New("object body is required")
	}
	if opts.Size < 0 {
		return storage.ObjectInfo{}, errors.New("object size cannot be negative")
	}

	if len(opts.SHA256) != 64 {
		return storage.ObjectInfo{}, errors.New("SHA-256 must be a 64-character hexadecimal digest")
	}

	if _, err := hex.DecodeString(opts.SHA256); err != nil {
		return storage.ObjectInfo{}, errors.New("invalid SHA-256 digest")
	}

	digest := strings.ToLower(opts.SHA256)

	uploader := manager.NewUploader(s.client.API, func(u *manager.Uploader) {
		u.PartSize = s.client.Config.MultipartPartSize
		u.Concurrency = s.client.Config.MultipartConcurrency
	})

	size := opts.Size

	_, err := uploader.Upload(ctx, &s3client.PutObjectInput{
		Bucket:        aws.String(s.client.Bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: &size,
		Metadata: map[string]string{
			"sha256": digest,
		},
	})
	if err != nil {
		return storage.ObjectInfo{}, fmt.Errorf("upload object %q: %w", key, err)
	}

	info, err := s.Head(ctx, key)
	if err != nil {
		return storage.ObjectInfo{}, fmt.Errorf("verify uploaded object %q: %w", key, err)
	}

	if info.Size != opts.Size || info.SHA256 != digest {
		return storage.ObjectInfo{}, fmt.Errorf(
			"uploaded object verification failed: expected size=%d sha256=%s, got size=%d sha256=%s",
			opts.Size,
			digest,
			info.Size,
			info.SHA256,
		)
	}

	return info, nil
}

func (s *Store) Head(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if key == "" {
		return storage.ObjectInfo{}, errors.New("object key is required")
	}

	output, err := s.client.API.HeadObject(ctx, &s3client.HeadObjectInput{
		Bucket: aws.String(s.client.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return storage.ObjectInfo{}, fmt.Errorf(
				"%w: %s", storage.ErrObjectNotFound, key,
			)
		}
		return storage.ObjectInfo{}, fmt.Errorf("head object %q: %w", key, err)
	}

	info := storage.ObjectInfo{
		Key:  key,
		ETag: aws.ToString(output.ETag),
	}

	if output.ContentLength != nil {
		info.Size = *output.ContentLength
	}

	if output.LastModified != nil {
		info.LastModified = *output.LastModified
	}

	if output.Metadata != nil {
		info.SHA256 = strings.ToLower(output.Metadata["sha256"])
	}

	return info, nil
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if key == "" {
		return nil, errors.New("object key is required")
	}

	output, err := s.client.API.GetObject(ctx, &s3client.GetObjectInput{
		Bucket: aws.String(s.client.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("%w: %s", storage.ErrObjectNotFound, key)
		}
		return nil, fmt.Errorf("get object %q: %w", key, err)
	}

	return output.Body, nil
}

func (s *Store) Delete(ctx context.Context, key string) error {
	if key == "" {
		return errors.New("object key is required")
	}

	_, err := s.client.API.DeleteObject(ctx, &s3client.DeleteObjectInput{
		Bucket: aws.String(s.client.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("delete object %q: %w", key, err)
	}

	return nil
}

func isNotFound(err error) bool {
	var apiErr interface {
		ErrorCode() string
	}

	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound"
	}

	return false
}

var _ storage.Store = (*Store)(nil)
