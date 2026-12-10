package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/codesbykunal/s3upload/internal/store"
)

// fakeQueue records what the worker decided.
type fakeQueue struct {
	result, reason string
	size           int64
	key            string
}

func (q *fakeQueue) Claim(context.Context, time.Duration) (*store.Job, []string, error) {
	return nil, nil, nil
}
func (q *fakeQueue) Stored(_ context.Context, _ *store.Job, size int64, key string) error {
	q.result, q.size, q.key = "STORED", size, key
	return nil
}
func (q *fakeQueue) Retry(_ context.Context, _ *store.Job, _ time.Time, why string) error {
	q.result, q.reason = "RETRY", why
	return nil
}
func (q *fakeQueue) GiveUp(_ context.Context, _ *store.Job, status, why string) error {
	q.result, q.reason = status, why
	return nil
}

// fakeUploader reads the stream like S3 would. If the stream errors, a real
// upload would be aborted; we record that.
type fakeUploader struct {
	got     int64
	aborted bool
}

func (u *fakeUploader) Upload(_ context.Context, _, _ string, body io.Reader) error {
	n, err := io.Copy(io.Discard, body)
	u.got = n
	if err != nil {
		u.aborted = true
		return err
	}
	return nil
}

// partner serves `size` bytes, or misbehaves.
func partner(status int, size, sendOnly int, msg string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != 200 {
			w.WriteHeader(status)
			fmt.Fprint(w, msg)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.Write(make([]byte, sendOnly)) // then the handler returns: connection closes short
	}))
}

func run(t *testing.T, srv *httptest.Server, attempt int, expiresIn time.Duration) (*fakeQueue, *fakeUploader) {
	t.Helper()
	q, up := &fakeQueue{}, &fakeUploader{}
	p := &Pool{Queue: q, Uploader: up, Client: srv.Client(), MaxAttempts: 5, Timeout: time.Minute,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	p.Process(context.Background(), &store.Job{OrderID: "NC-ORD-1", Type: "VIDEO", URL: srv.URL + "/v.mp4",
		ExpiresAt: time.Now().Add(expiresIn), Attempt: attempt})
	return q, up
}

func TestDownloadIsStored(t *testing.T) {
	srv := partner(200, 5<<20, 5<<20, "")
	defer srv.Close()
	q, up := run(t, srv, 1, time.Hour)
	if q.result != "STORED" || q.size != 5<<20 || up.got != 5<<20 || q.key != "recordings/NC-ORD-1/video.mp4" {
		t.Fatalf("got %+v, uploaded %d", q, up.got)
	}
}

func TestPartialDownloadIsAbortedAndRetried(t *testing.T) {
	srv := partner(200, 4<<20, 1<<20, "") // promises 4 MB, sends 1 MB
	defer srv.Close()
	q, up := run(t, srv, 1, time.Hour)
	if !up.aborted {
		t.Fatal("upload was not aborted")
	}
	if q.result != "RETRY" {
		t.Fatalf("result = %s (%s), want RETRY", q.result, q.reason)
	}
}

func TestExpiredLinkIsNotRetried(t *testing.T) {
	srv := partner(403, 0, 0, "<Error><Message>Request has expired</Message></Error>")
	defer srv.Close()
	if q, _ := run(t, srv, 1, time.Hour); q.result != "EXPIRED" {
		t.Fatalf("result = %s (%s), want EXPIRED", q.result, q.reason)
	}
}

func TestMissingFileFails(t *testing.T) {
	srv := partner(404, 0, 0, "NoSuchKey")
	defer srv.Close()
	if q, _ := run(t, srv, 1, time.Hour); q.result != "FAILED" {
		t.Fatalf("result = %s, want FAILED", q.result)
	}
}

func TestServerErrorIsRetried(t *testing.T) {
	srv := partner(503, 0, 0, "SlowDown")
	defer srv.Close()
	if q, _ := run(t, srv, 1, time.Hour); q.result != "RETRY" {
		t.Fatalf("result = %s, want RETRY", q.result)
	}
}

func TestNoRetryAfterLinkExpires(t *testing.T) {
	srv := partner(503, 0, 0, "SlowDown")
	defer srv.Close()
	// The next retry would be 4-8 s away, but the link has only 33 s left
	// and we never start with less than 30 s.
	q, _ := run(t, srv, 3, 33*time.Second)
	if q.result != "EXPIRED" {
		t.Fatalf("result = %s, want EXPIRED", q.result)
	}
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	srv := partner(503, 0, 0, "SlowDown")
	defer srv.Close()
	if q, _ := run(t, srv, 5, time.Hour); q.result != "FAILED" {
		t.Fatalf("result = %s, want FAILED", q.result)
	}
}

func TestErrorsDontLeakTheLink(t *testing.T) {
	srv := partner(200, 1, 1, "")
	srv.Close() // connection refused
	_, err := Copy(context.Background(), http.DefaultClient, &fakeUploader{}, srv.URL+"/a.mp3?X-Amz-Signature=secret", "k", "AUDIO")
	if err == nil || errors.Is(err, ErrPermanent) {
		t.Fatalf("err = %v, want a retryable error", err)
	}
	if s := err.Error(); strings.Contains(s, "Signature") || strings.Contains(s, srv.URL) {
		t.Fatalf("error leaks the pre-signed URL: %s", s)
	}
}
