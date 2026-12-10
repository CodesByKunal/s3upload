package fetch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/codesbykunal/s3upload/internal/recording"
	"github.com/codesbykunal/s3upload/internal/testutil"
	"github.com/codesbykunal/s3upload/internal/webhook"
)

func fetcherFor(p *testutil.Partner) *Fetcher {
	u, _ := url.Parse(p.URL)
	return &Fetcher{
		Client: NewHTTPClient(),
		Policy: webhook.HostPolicy{Allowed: []string{u.Host}, AllowInsecure: true},
	}
}

func rec(p *testutil.Partner, typ recording.Type) recording.Recording {
	ext := ".mp3"
	if typ == recording.TypeVideo {
		ext = ".mp4"
	}
	return recording.Recording{
		PharmacyOrderID: "NC-ORD-1", Type: typ,
		SourceURL:    p.URL + "/27-Nov-2026/f" + ext + "?X-Amz-Signature=abc",
		URLExpiresAt: time.Now().Add(time.Hour),
	}
}

func drain(t *testing.T, f *Fetcher, r recording.Recording, max int64) (*Download, []byte, error) {
	t.Helper()
	d, err := f.Open(context.Background(), r, max)
	if err != nil {
		return nil, nil, err
	}
	defer d.Close()
	b, err := io.ReadAll(d)
	return d, b, err
}

func TestDownloadStreamsAndHashes(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 3 << 20} })
	defer p.Close()
	d, body, err := drain(t, fetcherFor(p), rec(p, recording.TypeAudio), 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(body)) != 3<<20 || d.BytesRead() != 3<<20 {
		t.Fatalf("got %d bytes", len(body))
	}
	sum := sha256.Sum256(body)
	if d.SHA256() != hex.EncodeToString(sum[:]) {
		t.Fatal("sha256 mismatch")
	}
	if d.ContentType != "audio/mpeg" {
		t.Fatalf("content type %q", d.ContentType)
	}
}

func TestDownloadVideoWithoutContentLength(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour {
		return testutil.Behaviour{Size: 1 << 20, Header: testutil.MP4, NoLength: true}
	})
	defer p.Close()
	d, body, err := drain(t, fetcherFor(p), rec(p, recording.TypeVideo), 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) != 1<<20 || d.ContentType != "video/mp4" {
		t.Fatalf("len=%d type=%s", len(body), d.ContentType)
	}
}

func TestDownloadFailureClassification(t *testing.T) {
	cases := []struct {
		name string
		b    testutil.Behaviour
		typ  recording.Type
		max  int64
		want Kind
	}{
		{"expired link (S3 403 Request has expired)", testutil.Behaviour{Status: 403, S3Code: "AccessDenied", S3Message: "Request has expired"}, recording.TypeAudio, 1 << 30, Expired},
		{"tampered link (403 signature)", testutil.Behaviour{Status: 403, S3Code: "SignatureDoesNotMatch"}, recording.TypeAudio, 1 << 30, Permanent},
		{"file deleted (404)", testutil.Behaviour{Status: 404, S3Code: "NoSuchKey"}, recording.TypeAudio, 1 << 30, Permanent},
		{"throttled (503)", testutil.Behaviour{Status: 503, S3Code: "SlowDown"}, recording.TypeAudio, 1 << 30, Transient},
		{"server error (500)", testutil.Behaviour{Status: 500}, recording.TypeAudio, 1 << 30, Transient},
		{"empty file", testutil.Behaviour{Size: 0}, recording.TypeAudio, 1 << 30, Permanent},
		{"too large", testutil.Behaviour{Size: 2 << 20}, recording.TypeAudio, 1 << 20, Permanent},
		{"html error page with 200", testutil.Behaviour{Size: 100, ContentType: "text/html"}, recording.TypeAudio, 1 << 30, Permanent},
		{"wrong file type (mp4 sent for AUDIO)", testutil.Behaviour{Size: 1000, Header: testutil.MP4}, recording.TypeAudio, 1 << 30, Permanent},
		{"partial download (connection dropped)", testutil.Behaviour{Size: 4 << 20, SendOnly: 1 << 20}, recording.TypeAudio, 1 << 30, Transient},
		{"oversize without Content-Length", testutil.Behaviour{Size: 2 << 20, NoLength: true}, recording.TypeAudio, 1 << 20, Permanent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := testutil.NewPartner(func(int64) testutil.Behaviour { return c.b })
			defer p.Close()
			_, _, err := drain(t, fetcherFor(p), rec(p, c.typ), c.max)
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := Classify(err); got != c.want {
				t.Fatalf("Classify(%v) = %s, want %s", err, got, c.want)
			}
		})
	}
}

func TestDownloadLinkAlreadyExpiredMakesNoRequest(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 100} })
	defer p.Close()
	r := rec(p, recording.TypeAudio)
	r.URLExpiresAt = time.Now().Add(-time.Second)
	_, err := fetcherFor(p).Open(context.Background(), r, 1<<20)
	if Classify(err) != Expired {
		t.Fatalf("err = %v", err)
	}
	if p.Hits.Load() != 0 {
		t.Fatal("should not contact the partner with a dead link")
	}
}

func TestDownloadRefusesRedirects(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour {
		return testutil.Behaviour{RedirectTo: "http://169.254.169.254/latest/meta-data/"}
	})
	defer p.Close()
	_, err := fetcherFor(p).Open(context.Background(), rec(p, recording.TypeAudio), 1<<20)
	if Classify(err) != Permanent {
		t.Fatalf("err = %v", err)
	}
}

func TestDownloadRechecksHostPolicy(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 100} })
	defer p.Close()
	f := &Fetcher{Client: http.DefaultClient, Policy: webhook.HostPolicy{Allowed: []string{"elsewhere"}, AllowInsecure: true}}
	_, err := f.Open(context.Background(), rec(p, recording.TypeAudio), 1<<20)
	if Classify(err) != Permanent || p.Hits.Load() != 0 {
		t.Fatalf("err = %v hits = %d", err, p.Hits.Load())
	}
}

func TestNetworkErrorsDoNotLeakPresignedURL(t *testing.T) {
	p := testutil.NewPartner(func(int64) testutil.Behaviour { return testutil.Behaviour{Size: 100} })
	r := rec(p, recording.TypeAudio)
	f := fetcherFor(p)
	p.Close() // connection refused
	_, err := f.Open(context.Background(), r, 1<<20)
	if err == nil || Classify(err) != Transient {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "X-Amz-Signature") || strings.Contains(err.Error(), "?") {
		t.Fatalf("error leaks the pre-signed URL: %v", err)
	}
}
