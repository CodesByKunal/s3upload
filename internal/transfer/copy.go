// Package transfer moves a recording from the partner's storage into ours.
//
// This file is the heart of the service. The whole idea in one picture:
//
//	partner S3 ──HTTP GET (streamed)──▶ checkingReader ──▶ S3 multipart upload ──▶ our bucket
//	                                     counts bytes,       16 MB parts, 4 at a time;
//	                                     catches short       aborted if the reader
//	                                     downloads           returns an error
//
// The file is never held in memory or written to disk. At any moment we only
// hold the few 16 MB parts being uploaded, so a 2 GB video costs the same
// memory as a 2 MB audio file (~64 MB).
package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Uploader writes a stream to our bucket under key. The S3 implementation
// is in s3.go; tests use a fake.
type Uploader interface {
	Upload(ctx context.Context, key, contentType string, body io.Reader) error
}

// Errors that should NOT be retried. Anything else is retried.
var (
	ErrExpired   = errors.New("link expired")
	ErrPermanent = errors.New("permanent failure")
)

// ObjectKey is where a recording lives in our bucket: one fixed key per
// consultation, e.g. recordings/NC-ORD-20261127-0042/audio.mp3.
// Because the key is fixed, a retry overwrites the same object; it can
// never create a second copy.
func ObjectKey(orderID, recType string) string {
	if recType == "VIDEO" {
		return "recordings/" + orderID + "/video.mp4"
	}
	return "recordings/" + orderID + "/audio.mp3"
}

// Copy downloads url and streams it into our bucket under key.
// It returns the number of bytes stored.
func Copy(ctx context.Context, client *http.Client, up Uploader, url, key, recType string) (int64, error) {
	// 1. Start the download. Only the response headers are read here; the
	//    body is pulled on demand by the uploader below.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, fmt.Errorf("%w: bad url", ErrPermanent)
	}
	resp, err := client.Do(req)
	if err != nil {
		// Network trouble: worth retrying. (Go's error would include the
		// full pre-signed URL, which is a credential, so don't log it.)
		return 0, errors.New("could not reach partner storage")
	}
	defer resp.Body.Close()

	// 2. Decide what the status code means.
	if err := checkStatus(resp); err != nil {
		return 0, err
	}
	if resp.ContentLength == 0 {
		return 0, fmt.Errorf("%w: file is empty", ErrPermanent)
	}

	// 3. Stream it into S3. The uploader reads from `body` 16 MB at a time
	//    and uploads each part as soon as it's full.
	body := &checkingReader{r: resp.Body, want: resp.ContentLength}
	contentType := "audio/mpeg"
	if recType == "VIDEO" {
		contentType = "video/mp4"
	}
	err = up.Upload(ctx, key, contentType, body)

	// 4. If the download broke half way, the reader returned an error, the
	//    uploader aborted the multipart upload, and nothing was stored.
	if body.err != nil {
		return 0, body.err
	}
	if err != nil {
		return 0, fmt.Errorf("upload to S3 failed: %v", err)
	}
	return body.n, nil
}

// checkStatus turns the partner's HTTP status into retry / don't-retry.
func checkStatus(resp *http.Response) error {
	switch {
	case resp.StatusCode == http.StatusOK:
		return nil
	case resp.StatusCode == http.StatusForbidden:
		// S3 answers 403 "Request has expired" for a dead pre-signed link.
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		if strings.Contains(string(b), "expired") {
			return fmt.Errorf("%w: partner storage says the link has expired (403)", ErrExpired)
		}
		return fmt.Errorf("%w: partner storage refused the link (403)", ErrPermanent)
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("%w: file not found on partner storage (404)", ErrPermanent)
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return fmt.Errorf("partner storage busy or failing (%d)", resp.StatusCode)
	default:
		return fmt.Errorf("%w: unexpected HTTP %d from partner storage", ErrPermanent, resp.StatusCode)
	}
}

// checkingReader passes the download through while counting bytes. When the
// body ends, it checks we got everything the server promised
// (Content-Length). If not, it returns an error instead of io.EOF, which
// makes the uploader abort instead of completing a truncated file.
type checkingReader struct {
	r    io.Reader
	want int64 // Content-Length, or -1 if the server didn't send one
	n    int64
	err  error
}

func (c *checkingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	switch {
	case err == io.EOF && c.want >= 0 && c.n != c.want:
		c.err = fmt.Errorf("partial download: got %d of %d bytes", c.n, c.want)
	case err != nil && err != io.EOF:
		c.err = fmt.Errorf("download interrupted after %d bytes", c.n)
	}
	if c.err != nil {
		return n, c.err
	}
	return n, err
}
