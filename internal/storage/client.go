package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3client "github.com/aws/aws-sdk-go-v2/service/s3"
)

type Config struct {
	Endpoint             string
	Bucket               string
	Region               string
	AccessKeyID          string
	SecretAccessKey      string
	UsePathStyle         bool
	MultipartPartSize    int64
	MultipartConcurrency int
}

type Client struct {
	API    *s3client.Client
	Bucket string
	Config Config
}

func NewClient(ctx context.Context, cfg Config) (*Client, error) {
	if ctx == nil {
		return nil, errors.New("storage context cannot be nil")
	}

	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("storage bucket is required")
	}

	if strings.TrimSpace(cfg.Region) == "" {
		return nil, errors.New("storage region is required")
	}

	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, errors.New("storage credentials must be supplied together")
	}

	if cfg.MultipartPartSize < 5*1024*1024 {
		return nil, errors.New("multipart part size must be at least 5 MiB")
	}

	if cfg.MultipartConcurrency <= 0 {
		return nil, errors.New("multipart concurrency must be positive")
	}

	loadOptions := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}

	if cfg.AccessKeyID != "" {
		loadOptions = append(loadOptions,
			awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(
					cfg.AccessKeyID,
					cfg.SecretAccessKey,
					"",
				),
			),
		)
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load AWS SDK configuration: %w", err)
	}

	api := s3client.NewFromConfig(awsCfg, func(options *s3client.Options) {
		options.UsePathStyle = cfg.UsePathStyle

		if cfg.Endpoint != "" {
			options.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	})

	return &Client{
		API:    api,
		Bucket: cfg.Bucket,
		Config: cfg,
	}, nil
}

func (c *Client) CheckBucket(ctx context.Context) error {
	if c == nil || c.API == nil {
		return errors.New("S3 client is not initialized")
	}

	_, err := c.API.HeadBucket(ctx, &s3client.HeadBucketInput{
		Bucket: aws.String(c.Bucket),
	})
	if err != nil {
		return fmt.Errorf("check object storage bucket %q: %w", c.Bucket, err)
	}

	return nil
}