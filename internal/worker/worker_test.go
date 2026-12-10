package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codesbykunal/s3upload/internal/fetch"
	"github.com/codesbykunal/s3upload/internal/recording"
	"github.com/codesbykunal/s3upload/internal/storage"
	"github.com/codesbykunal/s3upload/internal/testutil"
	"github.com/codesbykunal/s3upload/internal/webhook"
)

// fakeStore records the outcome the worker writes.
type fakeStore struct {
	mu         sync.Mutex
	stored     *recording.StoredObject
	retryAt    time.Time
	retryMsg   string
	terminal   recording.Status
	termMsg    string
	leaseValid bool
	heartbeats int
}

func newStore() *fakeStore { return &fakeStore{leaseValid: true} }

func (f *fakeStore) Claim(context.Context, int, time.Duration, time.Duration) ([]recording.Recording, error) {
	return nil, nil
}
func (f *fakeStore) Heartbeat(context.Context, int64, int, time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	return f.leaseValid, nil
}
func (f *fakeStore) MarkStored(_ context.Context, _ int64, _ int, o recording.StoredObject) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.leaseValid {
		return false, nil
	}
	f.stored = &o
	return true, nil
}
func (f *fakeStore) MarkRetry(_ context.Context, _ int64, _ int, at time.Time, msg string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.leaseValid {
		return false, nil
	}
	f.retryAt, f.retryMsg = at, msg
	return true, nil
}
func (f *fakeStore) MarkTerminal(_ context.Context, _ int64, _ int, s recording.Status, msg string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.leaseValid {
		return false, nil
	}
	f.terminal, f.termMsg = s, msg
	return true, nil
}

// fakeUploader consumes the body like S3 would, and records what happened.
type fakeUploader struct {
	mu       sync.Mutex
	keys     []string
	bytes    int64
	sha      string
	bodyErr  error
	failWith error
	block    chan struct{}
}

func (u *fakeUploader) Bucket() string { return "recordings-test" }
func (u *fakeUploader) Upload(ctx context.Context, o storage.Object) error {
	if u.block != nil {
		select {
		case <-u.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h := sha256.New()
	n, err := io.Copy(h, o.Body)
	u.mu.Lock()
	defer u.mu.Unlock()
	u.keys = append(u.keys, o.Key)
	if err != nil {
		u.bodyErr = err
		return errors.New("upload aborted: " + err.Error()) // the real uploader aborts the MPU here
	}
	if u.failWith != nil {
		return u.failWith
	}
	u.bytes, u.sha = n, hex.EncodeToString(h.Sum(nil))
	return nil
}

func newPool(p *testutil.Partner, st *fakeStore, up *fakeUploader) *Pool {
	u, _ := url.Parse(p.URL)
	return &Pool{
		Cfg: Config{
			Workers: 2, PollInterval: time.Second, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour,
			MaxAttempts: 5, BackoffBase: 2 * time.Second, BackoffMax: time.Minute,
			ExpirySafety: 30 * time.Second, DownloadTimeout: time.Minute,
			MaxAudioBytes: 50 << 20, MaxVideoBytes: 100 << 20, KeyPrefix: "consultations",
		},
		Store: st,
		Fetcher: &fetch.Fetcher{Client: fetch.NewHTTPClient(),
			Policy: webhook.HostPolicy{Allowed: []string{u.Host}, AllowInsecure: true}},
		Uploader: up,
	}
}

func claimed(p *testutil.Partner, typ recording.Type, attempt int) recording.Recording {
	ext := ".mp3"
	if typ == recording.TypeVideo {
		ext = ".mp4"
	}
	return recording.Recording{
		ID: 1, PharmacyOrderID: "NC-ORD-20261127-0042", Type: typ, Status: recording.StatusDownloading,
		SourcePath:   "27-Nov-2026/76b39117-9d2a-4865-a72c-fb75ae24225c" + ext,
		SourceURL:    p.URL + "/27-Nov-2026/76b39117-9d2a-4865-a72c-fb75ae24225c" + ext + "?X-Amz-Signature=x",
		URLExpiresAt: time.Now().Add(time.Hour), Attempts: attempt,
	}
}

func TestProcessStoresRecording(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour {
		return testutil.Behaviour{Size: 20 << 20, Header: testutil.MP4, ContentType: "video/mp4"}
	})
	defer p.Close()
	st, up := newStore(), &fakeUploader{}
	newPool(p, st, up).Process(context.Background(), claimed(p, recording.TypeVideo, 1))

	if st.stored == nil {
		t.Fatalf("not stored; retry=%q terminal=%s %q", st.retryMsg, st.terminal, st.termMsg)
	}
	want := "consultations/NC-ORD-20261127-0042/video/76b39117-9d2a-4865-a72c-fb75ae24225c.mp4"
	if st.stored.Key != want || st.stored.Bucket != "recordings-test" {
		t.Fatalf("stored at %s/%s, want key %s", st.stored.Bucket, st.stored.Key, want)
	}
	if st.stored.SizeBytes != 20<<20 || up.bytes != 20<<20 || st.stored.SHA256 != up.sha {
		t.Fatalf("size/sha mismatch: %+v uploaded=%d %s", st.stored, up.bytes, up.sha)
	}
	if st.stored.ContentType != "video/mp4" {
		t.Fatalf("content type %s", st.stored.ContentType)
	}
}

func TestProcessPartialDownloadIsAbortedAndRetried(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour {
		return testutil.Behaviour{Size: 8 << 20, SendOnly: 3 << 20, Header: testutil.MP4}
	})
	defer p.Close()
	st, up := newStore(), &fakeUploader{}
	r := claimed(p, recording.TypeVideo, 1)
	before := time.Now()
	newPool(p, st, up).Process(context.Background(), r)

	if st.stored != nil {
		t.Fatal("a partial download must never be marked STORED")
	}
	if up.bodyErr == nil {
		t.Fatal("uploader should have seen the body error (so it aborts the multipart upload)")
	}
	if st.retryAt.IsZero() || !strings.Contains(st.retryMsg, "interrupted") && !strings.Contains(st.retryMsg, "partial") {
		t.Fatalf("expected a retry for a partial download, got retry=%v %q terminal=%s", st.retryAt, st.retryMsg, st.terminal)
	}
	if d := st.retryAt.Sub(before); d < time.Second || d > 3*time.Second {
		t.Fatalf("first retry after %v, want 1-2s backoff", d)
	}
}

func TestProcessTransientErrorRetriesWithBackoff(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Status: 503, S3Code: "SlowDown"} })
	defer p.Close()
	st := newStore()
	newPool(p, st, &fakeUploader{}).Process(context.Background(), claimed(p, recording.TypeAudio, 3))
	if st.retryAt.IsZero() {
		t.Fatalf("expected retry; terminal=%s %q", st.terminal, st.termMsg)
	}
	// attempt 3: base 2s << 2 = 8s, equal jitter → [4s, 8s]
	if d := time.Until(st.retryAt); d < 3*time.Second || d > 9*time.Second {
		t.Fatalf("retry in %v, want 4-8s", d)
	}
}

func TestProcessExpiredLinkIsTerminal(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour {
		return testutil.Behaviour{Status: 403, S3Code: "AccessDenied", S3Message: "Request has expired"}
	})
	defer p.Close()
	st, up := newStore(), &fakeUploader{}
	newPool(p, st, up).Process(context.Background(), claimed(p, recording.TypeAudio, 1))
	if st.terminal != recording.StatusExpired {
		t.Fatalf("terminal = %q (retry %q)", st.terminal, st.retryMsg)
	}
	if len(up.keys) != 0 {
		t.Fatal("nothing should be uploaded")
	}
}

func TestProcessDoesNotRetryPastLinkExpiry(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Status: 500} })
	defer p.Close()
	st := newStore()
	r := claimed(p, recording.TypeAudio, 4) // backoff 8-16s
	r.URLExpiresAt = time.Now().Add(35 * time.Second)
	newPool(p, st, &fakeUploader{}).Process(context.Background(), r)
	if st.terminal != recording.StatusExpired || !strings.Contains(st.termMsg, "expires before the next retry") {
		t.Fatalf("terminal=%q msg=%q retry=%v", st.terminal, st.termMsg, st.retryAt)
	}
}

func TestProcessGivesUpAfterMaxAttempts(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Status: 500} })
	defer p.Close()
	st := newStore()
	newPool(p, st, &fakeUploader{}).Process(context.Background(), claimed(p, recording.TypeAudio, 5))
	if st.terminal != recording.StatusFailed || !strings.Contains(st.termMsg, "gave up after 5 attempts") {
		t.Fatalf("terminal=%q msg=%q", st.terminal, st.termMsg)
	}
}

func TestProcessPermanentErrorFailsImmediately(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Status: 404, S3Code: "NoSuchKey"} })
	defer p.Close()
	st := newStore()
	newPool(p, st, &fakeUploader{}).Process(context.Background(), claimed(p, recording.TypeAudio, 1))
	if st.terminal != recording.StatusFailed || !strings.Contains(st.termMsg, "404") {
		t.Fatalf("terminal=%q msg=%q", st.terminal, st.termMsg)
	}
}

func TestProcessS3FailureIsRetried(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 1 << 20} })
	defer p.Close()
	st := newStore()
	newPool(p, st, &fakeUploader{failWith: errors.New("InternalError")}).Process(context.Background(), claimed(p, recording.TypeAudio, 1))
	if st.retryAt.IsZero() || !strings.Contains(st.retryMsg, "upload to S3 failed") {
		t.Fatalf("retry=%v msg=%q terminal=%s", st.retryAt, st.retryMsg, st.terminal)
	}
}

func TestProcessLeaseLostAbandonsTransfer(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 1 << 20} })
	defer p.Close()
	st := newStore()
	st.leaseValid = false // e.g. the sweeper reclaimed it and another worker took over
	up := &fakeUploader{block: make(chan struct{})}
	pool := newPool(p, st, up)
	pool.Cfg.HeartbeatInterval = 20 * time.Millisecond
	done := make(chan struct{})
	go func() { pool.Process(context.Background(), claimed(p, recording.TypeAudio, 1)); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("transfer was not abandoned after losing the lease")
	}
	if st.stored != nil || !st.retryAt.IsZero() || st.terminal != "" {
		t.Fatal("a worker without the lease must not write any outcome")
	}
}

func TestProcessShutdownRequeuesImmediately(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 1 << 20} })
	defer p.Close()
	st := newStore()
	up := &fakeUploader{block: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	newPool(p, st, up).Process(ctx, claimed(p, recording.TypeAudio, 1))
	if st.retryAt.IsZero() || time.Until(st.retryAt) > time.Second {
		t.Fatalf("expected immediate requeue on shutdown, got %v (terminal %s)", st.retryAt, st.terminal)
	}
}

func TestObjectKey(t *testing.T) {
	r := recording.Recording{PharmacyOrderID: "NC-ORD-1", Type: recording.TypeAudio, SourcePath: "27-Nov-2026/abc.mp3"}
	if k := ObjectKey("consultations", r); k != "consultations/NC-ORD-1/audio/abc.mp3" {
		t.Fatal(k)
	}
	r.SourcePath = "../../weird name?.mp3"
	if k := ObjectKey("consultations", r); k != "consultations/NC-ORD-1/audio/recording.mp3" {
		t.Fatal(k)
	}
}

func TestBackoff(t *testing.T) {
	for attempt := 1; attempt <= 30; attempt++ {
		want := min(2*time.Second<<min(attempt-1, 20), time.Minute)
		for i := 0; i < 50; i++ {
			d := Backoff(attempt, 2*time.Second, time.Minute)
			if d < want/2 || d > want {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, want/2, want)
			}
		}
	}
}
