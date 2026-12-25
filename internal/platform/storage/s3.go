package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// S3 stores objects in an S3-compatible bucket using AWS SDK for Go v2.
type S3 struct {
	client  *s3.Client
	bucket  string
	timeout time.Duration
	metrics *observability.Metrics
}

// NewS3 builds an S3 client. A custom Endpoint enables MinIO or other
// S3-compatible servers; static credentials are optional (the default AWS
// credential chain is used when they are absent).
func NewS3(ctx context.Context, cfg config.S3Config, m *observability.Metrics) (*S3, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("S3 bucket is required")
	}
	loadOpts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(cfg.Region)}
	if cfg.AccessKey != "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.ForcePathStyle
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	})
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return &S3{client: client, bucket: cfg.Bucket, timeout: timeout, metrics: m}, nil
}

// Backend implements Store.
func (s *S3) Backend() string { return "s3" }

// Bucket implements Store.
func (s *S3) Bucket() string { return s.bucket }

// Put uploads an object and returns a reference carrying its checksum. The
// SHA-256 is also attached as object metadata for forensic inspection.
func (s *S3) Put(ctx context.Context, key string, data []byte, contentType string) (ref ObjectRef, err error) {
	defer func() { recordOp(s.metrics, "put", err) }()
	if err := ValidateKey(key); err != nil {
		return ObjectRef{}, err
	}
	sum := Checksum(data)
	callCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err = s.client.PutObject(callCtx, &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		ContentType: aws.String(contentType),
		Metadata:    map[string]string{"sha256": sum},
	})
	if err != nil {
		return ObjectRef{}, fmt.Errorf("s3 put %q: %w", key, err)
	}
	return ObjectRef{Backend: "s3", Bucket: s.bucket, Key: key, SHA256: sum, Size: int64(len(data)), ContentType: contentType, CreatedAt: time.Now().UTC()}, nil
}

// Get downloads an object and verifies its checksum against the reference.
func (s *S3) Get(ctx context.Context, ref ObjectRef) (data []byte, err error) {
	defer func() { recordOp(s.metrics, "get", err) }()
	if err := ValidateKey(ref.Key); err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.GetObject(callCtx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(ref.Key),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound") {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("s3 get %q: %w", ref.Key, err)
	}
	defer out.Body.Close()
	data, err = io.ReadAll(io.LimitReader(out.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("read s3 object: %w", err)
	}
	if err := VerifyObject(ref, data); err != nil {
		return nil, err
	}
	return data, nil
}

// Delete removes an object; deleting a missing object succeeds.
func (s *S3) Delete(ctx context.Context, ref ObjectRef) (err error) {
	defer func() { recordOp(s.metrics, "delete", err) }()
	if err := ValidateKey(ref.Key); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if _, err := s.client.DeleteObject(callCtx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(ref.Key),
	}); err != nil {
		return fmt.Errorf("s3 delete %q: %w", ref.Key, err)
	}
	return nil
}
