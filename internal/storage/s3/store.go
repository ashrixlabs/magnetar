package s3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3client "github.com/aws/aws-sdk-go-v2/service/s3"
)

type ObjectInfo struct {
	Key          string
	Size         int64
	SHA256       string
	LastModified time.Time
	ETag         string
}

var ErrObjectNotFound = errors.New("object not found")
var ErrObjectIntegrityConflict = errors.New("object integrity conflict")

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

// Put must always verify after putting in s3 storage, to make sure
// The object was successfully stored
func (s *Store) Put(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (ObjectInfo, error) {
	if ctx == nil {
		return ObjectInfo{}, errors.New("context cannot be nil")
	}
	if key == "" {
		return ObjectInfo{}, errors.New("object key is required")
	}
	if body == nil {
		return ObjectInfo{}, errors.New("object body is required")
	}
	if size < 0 {
		return ObjectInfo{}, errors.New("object size cannot be negative")
	}

	if len(hash) != 32 {
		return ObjectInfo{}, errors.New("SHA-256 must be a 64-character hexadecimal digest")
	}

	uploader := manager.NewUploader(s.client.API, func(u *manager.Uploader) {
		u.PartSize = s.client.Config.MultipartPartSize
		u.Concurrency = s.client.Config.MultipartConcurrency
	})

	_, err := uploader.Upload(ctx, &s3client.PutObjectInput{
		Bucket:        aws.String(s.client.Bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: &size,
		Metadata: map[string]string{
			"sha256": hex.EncodeToString(hash[:]),
		},
	})

	if err != nil {
		return ObjectInfo{}, fmt.Errorf("upload object %q: %w", key, err)
	}

	info, err := s.Head(ctx, key)
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("verify uploaded object %q: %w", key, err)
	}

	exists, err := s.Verify(ctx, key, hash, size)

	if err != nil {
		return ObjectInfo{}, fmt.Errorf("verify uploaded object %q: %w", key, err)
	}

	if !exists {
		return ObjectInfo{}, fmt.Errorf("uploaded object %q is missing", key)
	}

	return info, nil
}

func (s *Store) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if key == "" {
		return ObjectInfo{}, errors.New("object key is required")
	}

	output, err := s.client.API.HeadObject(ctx, &s3client.HeadObjectInput{
		Bucket: aws.String(s.client.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return ObjectInfo{}, fmt.Errorf(
				"%w: %s", ErrObjectNotFound, key,
			)
		}
		return ObjectInfo{}, fmt.Errorf("head object %q: %w", key, err)
	}

	info := ObjectInfo{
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
			return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
		}
		return nil, fmt.Errorf("get object %q: %w", key, err)
	}

	return output.Body, nil
}

func (s *Store) GetSignedURL(ctx context.Context,key string,ttl time.Duration) (string, error) {
    if key == "" {
        return "", errors.New("object key is required")
    }

    if ttl <= 0 {
        return "", errors.New("signed URL TTL must be positive")
    }

    presigner := s3.NewPresignClient(s.client.API)

    result, err := presigner.PresignGetObject(
        ctx,
        &s3.GetObjectInput{
            Bucket: aws.String(s.client.Bucket),
            Key:    aws.String(key),
        },
        s3.WithPresignExpires(ttl),
    )
    if err != nil {
        return "", fmt.Errorf("presign get object: %w", err)
    }
    return result.URL, nil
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

func (s *Store) Verify(ctx context.Context, objectKey string, expectedSHA256 []byte, expectedSize int64) (exists bool, err error) {
	if ctx == nil {
		return false, errors.New("context cannot be nil")
	}
	if objectKey == "" {
		return false, errors.New("object key is required")
	}
	if expectedSize < 0 {
		return false, errors.New("object size cannot be negative")
	}
	if len(expectedSHA256) != sha256.Size {
		return false, fmt.Errorf("verify object: invalid SHA-256")
	}

	info, err := s.Head(ctx, objectKey)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("head object %q: %w", objectKey, err)
	}

	if info.Size != expectedSize {
		return false, fmt.Errorf(
			"%w: object %q has size %d; expected %d",
			ErrObjectIntegrityConflict, objectKey, info.Size, expectedSize)
	}

	body, err := s.Get(ctx, objectKey)
	if err != nil {
		return false, fmt.Errorf("get object %q for verification: %w", objectKey, err)
	}
	defer body.Close()

	hash := sha256.New()

	n, err := io.Copy(hash, body)
	if err != nil {
		return false, fmt.Errorf("hash remote object %q: %w", objectKey, err)
	}

	if n != expectedSize {
		return false, fmt.Errorf(
			"%w: object %q content SHA-256 does not match",
			ErrObjectIntegrityConflict, objectKey)
	}

	actual := hash.Sum(nil)

	if !equalBytes(actual, expectedSHA256) {
		return false, fmt.Errorf(
			"%w: object %q content SHA-256 does not match",
			ErrObjectIntegrityConflict, objectKey,
		)
	}

	return true, nil
}

func (s *Store) List(ctx context.Context, continuationToken string, limit int32) ([]ObjectInfo, string, error) {
	if ctx == nil {
		return nil, "", errors.New("context cannot be nil")
	}
	if limit <= 0 {
		return nil, "", errors.New("list limit must be positive")
	}

	input := &s3client.ListObjectsV2Input{
		Bucket:  aws.String(s.client.Bucket),
		Prefix:  aws.String("objects/sha256/"),
		MaxKeys: aws.Int32(limit),
	}

	if continuationToken != "" {
		input.ContinuationToken = aws.String(continuationToken)
	}

	output, err := s.client.API.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, "", fmt.Errorf("list content objects: %w", err)
	}

	objects := make([]ObjectInfo, 0, len(output.Contents))

	for _, item := range output.Contents {
		if item.Key == nil {
			continue
		}

		info := ObjectInfo{
			Key:  *item.Key,
			ETag: aws.ToString(item.ETag),
		}

		if item.Size != nil {
			info.Size = *item.Size
		}
		if item.LastModified != nil {
			info.LastModified = *item.LastModified
		}

		objects = append(objects, info)
	}

	nextToken := ""
	if aws.ToBool(output.IsTruncated) {
		nextToken = aws.ToString(output.NextContinuationToken)
		if nextToken == "" {
			return nil, "", errors.New(
				"S3 returned a truncated listing without a continuation token",
			)
		}
	}

	return objects, nextToken, nil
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

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}
