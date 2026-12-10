package storage

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/codesbykunal/s3upload/internal/testutil"
)

// fakeS3 implements the multipart subset of the S3 API in memory.
type fakeS3 struct {
	mu        sync.Mutex
	created   *s3.CreateMultipartUploadInput
	parts     int
	partBytes int64
	completed bool
	aborted   bool
	put       *s3.PutObjectInput
}

func (f *fakeS3) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	_, _ = io.Copy(io.Discard, in.Body)
	f.mu.Lock()
	f.put = in
	f.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}
func (f *fakeS3) CreateMultipartUpload(_ context.Context, in *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	f.mu.Lock()
	f.created = in
	f.mu.Unlock()
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("upload-1")}, nil
}
func (f *fakeS3) UploadPart(_ context.Context, in *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	n, _ := io.Copy(io.Discard, in.Body)
	f.mu.Lock()
	f.parts++
	f.partBytes += n
	f.mu.Unlock()
	return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
}
func (f *fakeS3) CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.mu.Lock()
	f.completed = true
	f.mu.Unlock()
	return &s3.CompleteMultipartUploadOutput{}, nil
}
func (f *fakeS3) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.mu.Lock()
	f.aborted = true
	f.mu.Unlock()
	return &s3.AbortMultipartUploadOutput{}, nil
}
func (f *fakeS3) GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return nil, errors.New("unused")
}
func (f *fakeS3) HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return nil, errors.New("unused")
}
func (f *fakeS3) ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return nil, errors.New("unused")
}

// failingReader yields n bytes and then an error, like a dropped download.
type failingReader struct {
	n   int64
	err error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.n <= 0 {
		return 0, r.err
	}
	if int64(len(p)) > r.n {
		p = p[:r.n]
	}
	n, _ := testutil.Pattern{}.Read(p)
	r.n -= int64(n)
	return n, nil
}

func opts() S3Options {
	return S3Options{Bucket: "b", SSE: "aws:kms", KMSKeyID: "alias/recordings", PartSize: 5 << 20, Concurrency: 2}
}

func TestUploadStreamsLargeBodyInParts(t *testing.T) {
	f := &fakeS3{}
	body := io.LimitReader(testutil.Pattern{}, 23<<20) // 23 MB → 5 parts of 5 MB
	if err := NewS3(f, opts()).Upload(context.Background(), Object{Key: "k", Body: body, ContentType: "video/mp4"}); err != nil {
		t.Fatal(err)
	}
	if !f.completed || f.aborted || f.parts != 5 || f.partBytes != 23<<20 {
		t.Fatalf("completed=%v aborted=%v parts=%d bytes=%d", f.completed, f.aborted, f.parts, f.partBytes)
	}
	if f.created.ServerSideEncryption != types.ServerSideEncryptionAwsKms || aws.ToString(f.created.SSEKMSKeyId) != "alias/recordings" {
		t.Fatalf("SSE not requested: %+v", f.created)
	}
}

func TestUploadAbortsMultipartOnBodyError(t *testing.T) {
	f := &fakeS3{}
	cause := errors.New("download interrupted")
	err := NewS3(f, opts()).Upload(context.Background(), Object{
		Key: "k", Body: &failingReader{n: 12 << 20, err: cause}, ContentType: "video/mp4",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !f.aborted || f.completed {
		t.Fatalf("aborted=%v completed=%v: a failed stream must abort the multipart upload, never complete it", f.aborted, f.completed)
	}
}

func TestUploadAbortsWhenContextCancelled(t *testing.T) {
	f := &fakeS3{}
	ctx, cancel := context.WithCancel(context.Background())
	r := &failingReader{n: 12 << 20, err: context.Canceled}
	cancel()
	_ = NewS3(f, opts()).Upload(ctx, Object{Key: "k", Body: r, ContentType: "video/mp4"})
	if f.completed {
		t.Fatal("cancelled upload must not complete")
	}
}
