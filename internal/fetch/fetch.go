// Package fetch downloads a recording from the partner's pre-signed URL as a
// stream, and classifies every failure as transient (retry), permanent (give
// up) or expired (give up, the link is dead).
package fetch

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/codesbykunal/s3upload/internal/recording"
	"github.com/codesbykunal/s3upload/internal/webhook"
)

// Kind classifies a failure.
type Kind int

const (
	Transient Kind = iota // network blip, 5xx, throttling, truncated body
	Permanent             // 404, bad signature, wrong file type, too big, empty
	Expired               // the pre-signed link is no longer valid
)

func (k Kind) String() string {
	return [...]string{"transient", "permanent", "expired"}[k]
}

// Error is a classified download failure.
type Error struct {
	Kind Kind
	Msg  string
	Err  error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Kind, e.Msg, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Kind, e.Msg)
}

func (e *Error) Unwrap() error { return e.Err }

// Classify returns the Kind of err. Unclassified errors are transient.
func Classify(err error) Kind {
	var fe *Error
	if errors.As(err, &fe) {
		return fe.Kind
	}
	return Transient
}

// Fetcher opens recording downloads.
type Fetcher struct {
	Client *http.Client
	Policy webhook.HostPolicy
	Now    func() time.Time
}

// NewHTTPClient returns a client suited for large downloads from S3:
// bounded connect and header timeouts, but no overall timeout (a 2 GB body can
// legitimately take many minutes; the caller's context bounds it instead),
// and no redirects (a redirect could point anywhere, defeating the SSRF
// allow-list).
func NewHTTPClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = http.ProxyFromEnvironment
	t.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	t.TLSHandshakeTimeout = 10 * time.Second
	t.ResponseHeaderTimeout = 30 * time.Second
	t.MaxIdleConnsPerHost = 16
	return &http.Client{
		Transport: t,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return &Error{Kind: Permanent, Msg: "partner storage answered with a redirect"}
		},
	}
}

// Download is an open recording stream. Read it to the end; Read returns a
// classified *Error if the body turns out to be truncated, oversized or empty.
type Download struct {
	ContentType   string // canonical type we will store (audio/mpeg, video/mp4)
	ContentLength int64  // -1 if the server did not say

	body    io.ReadCloser
	r       *bufio.Reader
	max     int64
	n       int64
	sum     hash.Hash
	err     error
	started time.Time
}

// Open issues the GET, checks the response and sniffs the first bytes. It
// does not read the body beyond that.
func (f *Fetcher) Open(ctx context.Context, rec recording.Recording, maxBytes int64) (*Download, error) {
	now := time.Now
	if f.Now != nil {
		now = f.Now
	}
	// Re-check the URL: the row could have been written by an older version
	// with a looser policy, or edited by hand.
	if _, err := f.Policy.Check(rec.SourceURL); err != nil {
		return nil, &Error{Kind: Permanent, Msg: "recording URL rejected", Err: err}
	}
	if !now().Before(rec.URLExpiresAt) {
		return nil, &Error{Kind: Expired, Msg: "recording link expired before download started"}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rec.SourceURL, nil)
	if err != nil {
		return nil, &Error{Kind: Permanent, Msg: "building request", Err: err}
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		var fe *Error
		if errors.As(err, &fe) {
			return nil, fe
		}
		// *url.Error embeds the full URL, which includes the pre-signed
		// credentials. Keep only the cause so it never reaches logs or the DB.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, &Error{Kind: Transient, Msg: "request to " + req.URL.Host + " failed", Err: err}
	}

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		resp.Body.Close()
		return nil, classifyStatus(resp.StatusCode, snippet, now().After(rec.URLExpiresAt))
	}

	if resp.ContentLength == 0 {
		resp.Body.Close()
		return nil, &Error{Kind: Permanent, Msg: "recording is empty (Content-Length: 0)"}
	}
	if resp.ContentLength > maxBytes {
		resp.Body.Close()
		return nil, &Error{Kind: Permanent, Msg: fmt.Sprintf("recording is %d bytes, over the %d byte limit", resp.ContentLength, maxBytes)}
	}
	if bad := badContentType(resp.Header.Get("Content-Type")); bad != "" {
		resp.Body.Close()
		return nil, &Error{Kind: Permanent, Msg: "partner returned " + bad + " instead of a media file"}
	}

	d := &Download{
		ContentLength: resp.ContentLength,
		body:          resp.Body,
		r:             bufio.NewReaderSize(resp.Body, 64<<10),
		max:           maxBytes,
		sum:           sha256.New(),
		started:       now(),
	}
	head, err := d.r.Peek(12)
	if err != nil && len(head) == 0 {
		d.Close()
		if errors.Is(err, io.EOF) {
			return nil, &Error{Kind: Permanent, Msg: "recording is empty"}
		}
		return nil, &Error{Kind: Transient, Msg: "reading first bytes", Err: err}
	}
	ct, ok := sniff(rec.Type, head)
	if !ok {
		d.Close()
		return nil, &Error{Kind: Permanent, Msg: fmt.Sprintf("file does not look like %s (first bytes %x)", rec.Type, head)}
	}
	d.ContentType = ct
	return d, nil
}

func classifyStatus(code int, body []byte, pastExpiry bool) error {
	msg := fmt.Sprintf("partner storage returned HTTP %d", code)
	if code := s3ErrorCode(body); code != "" {
		msg += " (" + code + ")"
	}
	switch {
	case code == http.StatusForbidden && (pastExpiry || bytes.Contains(body, []byte("Request has expired"))):
		return &Error{Kind: Expired, Msg: msg}
	case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code >= 500:
		return &Error{Kind: Transient, Msg: msg}
	case code >= 400:
		// 403 (bad signature), 404 (file deleted), 400 (malformed link):
		// retrying the same URL will not change the answer.
		return &Error{Kind: Permanent, Msg: msg}
	default:
		return &Error{Kind: Transient, Msg: msg}
	}
}

// s3ErrorCode pulls <Code>…</Code> out of an S3 XML error body.
func s3ErrorCode(body []byte) string {
	i := bytes.Index(body, []byte("<Code>"))
	j := bytes.Index(body, []byte("</Code>"))
	if i < 0 || j <= i+6 || j-i > 80 {
		return ""
	}
	return string(body[i+6 : j])
}

// badContentType rejects responses that are obviously an error page served
// with 200. Anything else (including binary/octet-stream, which S3 uses when
// no type was set on upload) is accepted and then checked by sniffing.
func badContentType(h string) string {
	if h == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(h)
	if err != nil {
		return ""
	}
	switch {
	case strings.HasPrefix(mt, "text/"), mt == "application/xml", mt == "application/json",
		mt == "application/xhtml+xml":
		return mt
	}
	return ""
}

// sniff checks magic bytes so we never store an HTML error page or the wrong
// kind of file under a recording key.
func sniff(t recording.Type, b []byte) (string, bool) {
	switch t {
	case recording.TypeAudio:
		if bytes.HasPrefix(b, []byte("ID3")) {
			return "audio/mpeg", true
		}
		if len(b) >= 2 && b[0] == 0xFF && b[1]&0xE0 == 0xE0 { // MPEG frame sync
			return "audio/mpeg", true
		}
	case recording.TypeVideo:
		if len(b) >= 8 {
			switch string(b[4:8]) {
			case "ftyp", "moov", "mdat", "free", "skip", "wide":
				return "video/mp4", true
			}
		}
	}
	return "", false
}

// Read streams the body while hashing and counting it. It turns a short body
// into a transient error (so the upload is aborted and retried) and an
// over-long body into a permanent one.
func (d *Download) Read(p []byte) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	n, err := d.r.Read(p)
	d.n += int64(n)
	d.sum.Write(p[:n])
	if d.n > d.max {
		d.err = &Error{Kind: Permanent, Msg: fmt.Sprintf("recording exceeded the %d byte limit", d.max)}
		return n, d.err
	}
	if d.ContentLength >= 0 && d.n > d.ContentLength {
		d.err = &Error{Kind: Transient, Msg: "received more bytes than Content-Length"}
		return n, d.err
	}
	switch {
	case err == nil:
		return n, nil
	case errors.Is(err, io.EOF):
		if d.n == 0 {
			d.err = &Error{Kind: Permanent, Msg: "recording is empty"}
			return n, d.err
		}
		if d.ContentLength >= 0 && d.n != d.ContentLength {
			d.err = &Error{Kind: Transient, Msg: fmt.Sprintf("partial download: got %d of %d bytes", d.n, d.ContentLength)}
			return n, d.err
		}
		return n, io.EOF
	default:
		// net/http reports a body shorter than Content-Length as
		// io.ErrUnexpectedEOF; connection resets land here too.
		d.err = &Error{Kind: Transient, Msg: fmt.Sprintf("download interrupted after %d bytes", d.n), Err: err}
		return n, d.err
	}
}

// Err is the classified error Read hit, if any. Upload libraries may wrap or
// replace the error they got from the body, so the worker checks this first.
func (d *Download) Err() error { return d.err }

func (d *Download) BytesRead() int64 { return d.n }

func (d *Download) SHA256() string { return hex.EncodeToString(d.sum.Sum(nil)) }

func (d *Download) Close() error { return d.body.Close() }
