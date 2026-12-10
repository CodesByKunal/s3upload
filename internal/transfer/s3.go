package transfer

import (
	"context"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
)

// S3 uploads to our private bucket with the AWS Transfer Manager.
//
// Given a stream, the Transfer Manager reads 16 MB, uploads it as one part,
// reads the next 16 MB, and so on (4 parts in flight at once). When the
// stream ends it completes the upload; if the stream returns an error it
// calls AbortMultipartUpload, so a broken download never becomes an object.
type S3 struct {
	tm      *transfermanager.Client
	bucket  string
	encrypt bool // ask S3 to encrypt with KMS (off for local S3s that don't support it)
}

func NewS3(client transfermanager.S3APIClient, bucket string, encrypt bool) *S3 {
	tm := transfermanager.New(client, func(o *transfermanager.Options) {
		o.PartSizeBytes = 16 << 20 // 16 MB parts: a 2 GB video is 128 parts
		o.Concurrency = 4          // ~64 MB of memory per upload, whatever the file size
		o.FailTimeout = 30 * time.Second
	})
	return &S3{tm: tm, bucket: bucket, encrypt: encrypt}
}

func (s *S3) Upload(ctx context.Context, key, contentType string, body io.Reader) error {
	in := &transfermanager.UploadObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        body,
		ContentType: aws.String(contentType),
	}
	if s.encrypt {
		in.ServerSideEncryption = tmtypes.ServerSideEncryptionAwsKms
	}
	_, err := s.tm.UploadObject(ctx, in)
	return err
}
