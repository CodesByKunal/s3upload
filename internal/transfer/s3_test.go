package transfer

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// fakeS3 records the multipart calls the Transfer Manager makes.
type fakeS3 struct {
	parts              int
	completed, aborted bool
}

func (f *fakeS3) CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("u1")}, nil
}
func (f *fakeS3) UploadPart(_ context.Context, in *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	io.Copy(io.Discard, in.Body)
	f.parts++
	return &s3.UploadPartOutput{ETag: aws.String("e")}, nil
}
func (f *fakeS3) CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.completed = true
	return &s3.CompleteMultipartUploadOutput{}, nil
}
func (f *fakeS3) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.aborted = true
	return &s3.AbortMultipartUploadOutput{}, nil
}
func (f *fakeS3) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	io.Copy(io.Discard, in.Body)
	return &s3.PutObjectOutput{}, nil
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

// brokenStream gives n bytes, then an error, like a download that dies.
type brokenStream struct{ n int }

func (b *brokenStream) Read(p []byte) (int, error) {
	if b.n <= 0 {
		return 0, errors.New("connection reset")
	}
	n := min(len(p), b.n)
	b.n -= n
	return n, nil
}

func TestLargeFileIsUploadedInParts(t *testing.T) {
	f := &fakeS3{}
	err := NewS3(f, "bucket", true).Upload(context.Background(), "k", "video/mp4", io.LimitReader(&brokenStream{n: 1 << 30}, 50<<20))
	if err != nil || !f.completed || f.parts != 4 { // 50 MB = 16+16+16+2
		t.Fatalf("err=%v completed=%v parts=%d", err, f.completed, f.parts)
	}
}

func TestBrokenDownloadAbortsTheUpload(t *testing.T) {
	f := &fakeS3{}
	err := NewS3(f, "bucket", true).Upload(context.Background(), "k", "video/mp4", &brokenStream{n: 40 << 20})
	if err == nil || !f.aborted || f.completed {
		t.Fatalf("err=%v aborted=%v completed=%v: a broken stream must never complete", err, f.aborted, f.completed)
	}
}
