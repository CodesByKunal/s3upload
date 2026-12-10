// Package storage writes recordings to our private S3 bucket.
package storage

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
)

// Object is what we upload.
type Object struct {
	Key         string
	Body        io.Reader // streamed, never buffered whole
	ContentType string
	Metadata    map[string]string
}

// Uploader is what the worker needs from storage.
type Uploader interface {
	Upload(ctx context.Context, o Object) error
	Bucket() string
}

type S3 struct {
	tm     *transfermanager.Client
	bucket string
	sse    string
	kmsKey string
}

type S3Options struct {
	Bucket      string
	SSE         string // "AES256", "aws:kms" or ""
	KMSKeyID    string
	PartSize    int64
	Concurrency int
}

// NewS3 builds a streaming multipart uploader.
//
// Memory per upload is about PartSize x Concurrency (16 MB x 4 = 64 MB by
// default) regardless of file size, so a 2 GB video costs the same RAM as a
// 20 MB one. With W workers the process needs roughly W x 64 MB for buffers.
func NewS3(client transfermanager.S3APIClient, o S3Options) *S3 {
	tm := transfermanager.New(client, func(opts *transfermanager.Options) {
		opts.PartSizeBytes = o.PartSize
		opts.MultipartUploadThreshold = o.PartSize
		opts.Concurrency = o.Concurrency
		// Abort the multipart upload with a fresh context even when ours was
		// cancelled, so failed transfers don't leave orphaned parts behind.
		opts.FailTimeout = 30 * time.Second
	})
	return &S3{tm: tm, bucket: o.Bucket, sse: o.SSE, kmsKey: o.KMSKeyID}
}

func (s *S3) Bucket() string { return s.bucket }

func (s *S3) Upload(ctx context.Context, o Object) error {
	in := &transfermanager.UploadObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(o.Key),
		Body:        o.Body,
		ContentType: aws.String(o.ContentType),
		Metadata:    o.Metadata,
	}
	switch s.sse {
	case "aws:kms":
		in.ServerSideEncryption = tmtypes.ServerSideEncryptionAwsKms
		if s.kmsKey != "" {
			in.SSEKMSKeyID = aws.String(s.kmsKey)
		}
		in.BucketKeyEnabled = aws.Bool(true)
	case "AES256":
		in.ServerSideEncryption = tmtypes.ServerSideEncryptionAes256
	case "":
	default:
		return fmt.Errorf("unsupported S3_SSE %q", s.sse)
	}
	_, err := s.tm.UploadObject(ctx, in)
	return err
}
