package seaweedfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Spike for ADR-0008 (Go side). Mirrors the Java spike.

const bucket = "uploads"

var (
	endpoint  string
	client    *s3.Client
	presigner *s3.PresignClient
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	cfgPath, err := filepath.Abs("../../../deploy/compose/seaweedfs/s3.json")
	if err != nil {
		panic(err)
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "chrislusf/seaweedfs:4.48",
			Cmd: []string{"server", "-dir=/data", "-s3", "-s3.port=8333",
				"-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100"},
			ExposedPorts: []string{"8333/tcp"},
			Files: []testcontainers.ContainerFile{{
				HostFilePath: cfgPath, ContainerFilePath: "/etc/seaweedfs/s3.json", FileMode: 0o644,
			}},
			WaitingFor: wait.ForHTTP("/").WithPort("8333/tcp").
				WithStatusCodeMatcher(func(s int) bool { return s == 200 || s == 403 }).
				WithStartupTimeout(2 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		panic(err)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "8333/tcp")
	endpoint = fmt.Sprintf("http://%s:%s", host, port.Port())

	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("devaccesskey", "devsecretkey", ""),
	}
	client = s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	presigner = s3.NewPresignClient(client)

	if err := createBucketWithRetry(ctx); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

// The S3 gateway answers before the filer/volume are ready for writes; retry.
func createBucketWithRetry(ctx context.Context) error {
	var last error
	for i := 0; i < 30; i++ {
		_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		var owned *types.BucketAlreadyOwnedByYou
		if err == nil || errors.As(err, &owned) {
			return nil
		}
		last = err
		time.Sleep(time.Second)
	}
	return last
}

func newKey() string { return fmt.Sprintf("%d/source", time.Now().UnixNano()) }

func doPresigned(t *testing.T, req *v4.PresignedHTTPRequest, body []byte) *http.Response {
	t.Helper()
	httpReq, err := http.NewRequest(req.Method, req.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range req.SignedHeader {
		if http.CanonicalHeaderKey(name) == "Host" {
			continue
		}
		for _, v := range values {
			httpReq.Header.Add(name, v)
		}
	}
	httpReq.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestPresignedPutThenPresignedGetRoundTrips(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	body := []byte("fake video bytes")

	put, err := presigner.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), ContentType: aws.String("video/mp4"),
	}, s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	resp := doPresigned(t, put, body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("presigned PUT: status %d", resp.StatusCode)
	}

	get, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
		s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	getResp := doPresigned(t, get, nil)
	defer getResp.Body.Close()
	got, _ := io.ReadAll(getResp.Body)
	if getResp.StatusCode != 200 || !bytes.Equal(got, body) {
		t.Fatalf("presigned GET: status %d body %q", getResp.StatusCode, got)
	}
}

func TestMultipartUploadWithPresignedPartsCompletes(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), ContentType: aws.String("video/mp4"),
	})
	if err != nil {
		t.Fatal(err)
	}
	parts := [][]byte{bytes.Repeat([]byte("a"), 5*1024*1024), bytes.Repeat([]byte("b"), 1024)}
	var completed []types.CompletedPart
	for i, data := range parts {
		n := int32(i + 1)
		req, err := presigner.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(n),
		}, s3.WithPresignExpires(10*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		resp := doPresigned(t, req, data)
		resp.Body.Close()
		etag := resp.Header.Get("ETag")
		if resp.StatusCode != 200 || etag == "" {
			t.Fatalf("part %d: status %d etag %q", n, resp.StatusCode, etag)
		}
		completed = append(completed, types.CompletedPart{PartNumber: aws.Int32(n), ETag: aws.String(etag)})
	}

	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(parts[0]) + len(parts[1])); aws.ToInt64(head.ContentLength) != want {
		t.Fatalf("content length %d want %d", aws.ToInt64(head.ContentLength), want)
	}

	obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer obj.Body.Close()
	got, err := io.ReadAll(obj.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, append(append([]byte{}, parts[0]...), parts[1]...)) {
		t.Fatalf("downloaded bytes differ from part1+part2 (got %d bytes)", len(got))
	}
}

func isListed(ctx context.Context, uploadID *string) (bool, error) {
	list, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		return false, err
	}
	for _, u := range list.Uploads {
		if aws.ToString(u.UploadId) == aws.ToString(uploadID) {
			return true, nil
		}
	}
	return false, nil
}

func TestAbortedMultipartUploadIsNoLongerListed(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	uploaded, err := client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("some bytes")),
	})
	if err != nil {
		t.Fatal(err)
	}

	listed, err := isListed(ctx, created.UploadId)
	if err != nil {
		t.Fatal(err)
	}
	if !listed {
		t.Fatalf("upload %s not listed before abort", aws.ToString(created.UploadId))
	}

	if _, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
	}); err != nil {
		t.Fatal(err)
	}

	listed, err = isListed(ctx, created.UploadId)
	if err != nil {
		t.Fatal(err)
	}
	if listed {
		t.Fatalf("aborted upload %s still listed", aws.ToString(created.UploadId))
	}

	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{
			{PartNumber: aws.Int32(1), ETag: uploaded.ETag},
		}},
	})
	if err == nil {
		t.Fatal("CompleteMultipartUpload on aborted upload succeeded, want error")
	}
}

func TestHeadOnMissingObjectReturns404(t *testing.T) {
	_, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(newKey())})
	var respErr *smithyhttp.ResponseError
	if !errors.As(err, &respErr) || respErr.HTTPStatusCode() != 404 {
		t.Fatalf("expected 404, got %v", err)
	}
}

func TestUnsignedRequestIsRejected(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("x")),
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, err := http.Get(endpoint + "/" + bucket + "/" + key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("unsigned GET: status %d, want 403", resp.StatusCode)
	}
}
