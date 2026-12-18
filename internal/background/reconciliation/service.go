package reconciliation

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
)

type ContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error)
	ListAfter(ctx context.Context, afterSHA256 []byte, limit int) ([]ingestion.ContentObject, error)
}

type ObjectStore interface {
	Head(ctx context.Context, key string) (s3.ObjectInfo, error)
	Verify(ctx context.Context, key string, expectedSHA256 []byte, expectedSize int64) (bool, error)
	List(ctx context.Context, continuationToken string, limit int32) ([]s3.ObjectInfo, string, error)
}

type Config struct {
	BatchSize     int
	VerifyContent bool
	OrphanGrace   time.Duration
}

type Reporter interface {
	Report(ctx context.Context, issue Issue) error
}

type LoggerReporter struct {
	logger *slog.Logger
}

func NewLoggerReporter(logger *slog.Logger) *LoggerReporter {
	if logger == nil {
		logger = slog.Default()
	}

	return &LoggerReporter{logger: logger}
}

func (r *LoggerReporter) Report(
	ctx context.Context,
	issue Issue,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.logger.Error(
		"storage reconciliation issue",
		"kind", issue.Kind,
		"object_key", issue.ObjectKey,
		"sha256", issue.SHA256,
		"detail", issue.Detail,
		"detected_at", issue.DetectedAt,
	)

	return nil
}

type Service struct {
	repo     ContentObjectRepository
	objects  ObjectStore
	reporter Reporter
	config   Config
	now      func() time.Time
}

func New(
	repo ContentObjectRepository,
	objects ObjectStore,
	reporter Reporter,
	config Config,
) (*Service, error) {
	if repo == nil {
		return nil, errors.New("reconciliation repository is nil")
	}
	if objects == nil {
		return nil, errors.New("reconciliation object store is nil")
	}
	if reporter == nil {
		return nil, errors.New("reconciliation reporter is nil")
	}
	if config.BatchSize <= 0 {
		return nil, errors.New("reconciliation batch size must be positive")
	}

	return &Service{
		repo:     repo,
		objects:  objects,
		reporter: reporter,
		config:   config,
		now:      time.Now,
	}, nil
}

func (s *Service) RunOnce(ctx context.Context) (Result, error) {
	if ctx == nil {
		return Result{}, errors.New("reconciliation context is nil")
	}
	now := s.now().UTC()

	var result Result

	if err := s.scanDatabaseObjects(ctx, &result); err != nil {
		return result, err
	}

	if err := s.scanS3Objects(ctx, now, &result); err != nil {
		return result, err
	}

	return result, nil
}

func (s *Service) scanDatabaseObjects(
	ctx context.Context,
	result *Result,
) error {
	var cursor []byte

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		objects, err := s.repo.ListAfter(
			ctx,
			cursor,
			s.config.BatchSize,
		)
		if err != nil {
			return fmt.Errorf("list database content objects: %w", err)
		}

		if len(objects) == 0 {
			return nil
		}

		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				return err
			}

			result.DatabaseObjectsScanned++

			if err := s.checkDatabaseObject(ctx, object, result); err != nil {
				return err
			}

			cursor = append(cursor[:0], object.ContentSha256...)
		}

		if len(objects) < s.config.BatchSize {
			return nil
		}
	}
}

func (s *Service) checkDatabaseObject(
	ctx context.Context,
	object ingestion.ContentObject,
	result *Result,
) error {
	digestHex := hex.EncodeToString(object.ContentSha256)

	expectedKey, err := s3.ObjectKey(object.ContentSha256)
	if err != nil {
		return s.report(ctx, result, Issue{
			Kind:   IssueInvalidObjectKey,
			SHA256: digestHex,
			Detail: fmt.Sprintf("invalid database SHA-256: %v", err),
		})
	}

	if _, err := s3.ParseObjectKey(object.ObjectKey); err != nil {
		return s.report(ctx, result, Issue{
			Kind:      IssueInvalidObjectKey,
			ObjectKey: object.ObjectKey,
			SHA256:    digestHex,
			Detail:    fmt.Sprintf("invalid database object key: %v", err),
		})
	}

	if object.ObjectKey != expectedKey {
		if err := s.report(ctx, result, Issue{
			Kind:      IssueObjectKeyMismatch,
			ObjectKey: object.ObjectKey,
			SHA256:    digestHex,
			Detail:    fmt.Sprintf("expected deterministic key %q", expectedKey),
		}); err != nil {
			return err
		}
	}

	info, err := s.objects.Head(ctx, object.ObjectKey)
	if err != nil {
		if errors.Is(err, s3.ErrObjectNotFound) {
			return s.report(ctx, result, Issue{
				Kind:      IssueMissingObject,
				ObjectKey: object.ObjectKey,
				SHA256:    digestHex,
				Detail:    "database content object has no corresponding S3 object",
			})
		}

		// Network, permission, timeout, and service errors are inconclusive.
		return fmt.Errorf("head database object %q: %w", object.ObjectKey, err)
	}

	if info.Size != object.SizeBytes {
		if err := s.report(ctx, result, Issue{
			Kind:      IssueObjectSizeMismatch,
			ObjectKey: object.ObjectKey,
			SHA256:    digestHex,
			Detail: fmt.Sprintf(
				"database size is %d; S3 size is %d",
				object.SizeBytes,
				info.Size,
			),
		}); err != nil {
			return err
		}
	}

	if info.SHA256 != "" && info.SHA256 != digestHex {
		if err := s.report(ctx, result, Issue{
			Kind:      IssueObjectHashMismatch,
			ObjectKey: object.ObjectKey,
			SHA256:    digestHex,
			Detail: fmt.Sprintf(
				"S3 metadata SHA-256 is %s",
				info.SHA256,
			),
		}); err != nil {
			return err
		}
	}

	if s.config.VerifyContent {
		valid, err := s.objects.Verify(
			ctx,
			object.ObjectKey,
			object.ContentSha256,
			object.SizeBytes,
		)

		if errors.Is(err, s3.ErrObjectIntegrityConflict) {
			return s.report(ctx, result, Issue{
				Kind:      IssueObjectHashMismatch,
				ObjectKey: object.ObjectKey,
				SHA256:    digestHex,
				Detail:    "content object hash mismatch",
			})
		}

		if err != nil {
			return fmt.Errorf(
				"verify database object %q: %w",
				object.ObjectKey,
				err,
			)
		}

		if !valid {
			return s.report(ctx, result, Issue{
				Kind:      IssueObjectHashMismatch,
				ObjectKey: object.ObjectKey,
				SHA256:    digestHex,
				Detail:    "S3 object bytes do not match the database SHA-256 and size",
			})
		}
	}

	return nil
}

func (s *Service) scanS3Objects(
	ctx context.Context,
	now time.Time,
	result *Result,
) error {
	var token string

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		objects, nextToken, err := s.objects.List(
			ctx,
			token,
			int32(s.config.BatchSize),
		)
		if err != nil {
			return fmt.Errorf("list S3 content objects: %w", err)
		}

		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				return err
			}

			result.S3ObjectsScanned++

			if err := s.checkS3Object(ctx, now, object, result); err != nil {
				return err
			}
		}

		if nextToken == "" {
			return nil
		}

		token = nextToken
	}
}

func (s *Service) checkS3Object(
	ctx context.Context,
	now time.Time,
	object s3.ObjectInfo,
	result *Result,
) error {
	digest, err := s3.ParseObjectKey(object.Key)
	if err != nil {
		return s.report(ctx, result, Issue{
			Kind:      IssueInvalidObjectKey,
			ObjectKey: object.Key,
			Detail:    err.Error(),
		})
	}

	if object.LastModified.IsZero() ||
		object.LastModified.After(now.Add(-s.config.OrphanGrace)) {
		return nil
	}

	dbObject, err := s.repo.GetBySHA256(ctx, digest)
	if errors.Is(err, repository.ErrNotFound) {
		return s.report(ctx, result, Issue{
			Kind:      IssueOrphanObject,
			ObjectKey: object.Key,
			SHA256:    hex.EncodeToString(digest),
			Detail:    "S3 object has no corresponding content_objects record",
		})
	}
	if err != nil {
		return fmt.Errorf("lookup S3 object %q in database: %w", object.Key, err)
	}

	if dbObject.ObjectKey != object.Key {
		return s.report(ctx, result, Issue{
			Kind:      IssueObjectKeyMismatch,
			ObjectKey: object.Key,
			SHA256:    hex.EncodeToString(digest),
			Detail: fmt.Sprintf(
				"database maps this digest to %q",
				dbObject.ObjectKey,
			),
		})
	}

	return nil
}

func (s *Service) report(
	ctx context.Context,
	result *Result,
	issue Issue,
) error {
	issue.DetectedAt = s.now().UTC()

	if err := s.reporter.Report(ctx, issue); err != nil {
		return fmt.Errorf("report reconciliation issue: %w", err)
	}

	result.IssuesFound++
	return nil
}
