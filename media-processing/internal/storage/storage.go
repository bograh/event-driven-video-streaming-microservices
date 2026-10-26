// Package storage reads and writes the uploads and media buckets. Every S3 call goes through the
// storage breaker; 4xx answers mean storage is up, so they are returned without counting as failures.
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
)

// ErrNotFound means the object does not exist.
var ErrNotFound = errors.New("storage: object not found")

type Config struct {
	Endpoint  string
	Region    string
	AccessKey string
	SecretKey string
}

type Client struct {
	s3      *s3.Client
	breaker *breaker.Breaker
}

// New builds an S3 client for SeaweedFS: path-style, checksums only when required (spike findings).
func New(cfg Config, b *breaker.Breaker) *Client {
	return &Client{
		s3: s3.New(s3.Options{
			Region:                     cfg.Region,
			Credentials:                credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
			BaseEndpoint:               aws.String(cfg.Endpoint),
			UsePathStyle:               true,
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
			ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		}),
		breaker: b,
	}
}

// Bucket is one bucket of the client.
type Bucket struct {
	c    *Client
	name string
}

func (c *Client) Bucket(name string) *Bucket { return &Bucket{c: c, name: name} }

// call runs fn through the breaker. A 4xx answer is returned to the caller but counts as a success.
func (b *Bucket) call(ctx context.Context, fn func(context.Context) error) error {
	var clientErr error
	err := b.c.breaker.Run(ctx, func(ctx context.Context) error {
		err := fn(ctx)
		if isClientError(err) {
			clientErr = err
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return clientErr
}

func isClientError(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() >= 400 && re.HTTPStatusCode() < 500
}

func isNotFound(err error) bool {
	var nsk *types.NoSuchKey
	var re *awshttp.ResponseError
	return errors.As(err, &nsk) || (errors.As(err, &re) && re.HTTPStatusCode() == 404)
}

// Download writes the object to path. Only GetObject runs in the breaker: copying a large body would
// otherwise count as a slow call.
func (b *Bucket) Download(ctx context.Context, key, dst string) error {
	var out *s3.GetObjectOutput
	err := b.call(ctx, func(ctx context.Context) error {
		var err error
		out, err = b.c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(key)})
		return err
	})
	if isNotFound(err) {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, b.name, key)
	}
	if err != nil {
		return err
	}
	defer out.Body.Close()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, out.Body); err != nil {
		f.Close()
		return fmt.Errorf("storage: download %s: %w", key, err)
	}
	return f.Close()
}

// UploadFile puts one file under key.
func (b *Bucket) UploadFile(ctx context.Context, src, key, contentType string) error {
	return b.call(ctx, func(ctx context.Context) error {
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = b.c.s3.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(b.name), Key: aws.String(key), Body: f, ContentType: aws.String(contentType)})
		return err
	})
}

// UploadDir uploads every file under dir to prefix + its relative path (forward slashes). Keys are
// deterministic, so a redo overwrites (ADR-0043).
func (b *Bucket) UploadDir(ctx context.Context, dir, prefix string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		return b.UploadFile(ctx, p, prefix+filepath.ToSlash(rel), ContentType(p))
	})
}

// DeletePrefix deletes every object under prefix. Deleting nothing is success.
func (b *Bucket) DeletePrefix(ctx context.Context, prefix string) error {
	var token *string
	for {
		var page *s3.ListObjectsV2Output
		err := b.call(ctx, func(ctx context.Context) error {
			var err error
			page, err = b.c.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket: aws.String(b.name), Prefix: aws.String(prefix), ContinuationToken: token})
			return err
		})
		if err != nil {
			return err
		}
		for _, obj := range page.Contents {
			key := obj.Key
			if err := b.call(ctx, func(ctx context.Context) error {
				_, err := b.c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.name), Key: key})
				return err
			}); err != nil && !isNotFound(err) {
				return err
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		token = page.NextContinuationToken
	}
}

// ContentType maps the extensions Media Processing writes to their media types.
func ContentType(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	case ".m4s":
		return "video/iso.segment"
	case ".mp4":
		return "video/mp4"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	default:
		return "application/octet-stream"
	}
}
