// Package testutil provides a fake partner bucket for tests.
package testutil

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
)

// MP3 and MP4 are minimal valid file headers.
var (
	MP3 = []byte("ID3\x04\x00\x00\x00\x00\x00\x00")
	MP4 = []byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom")
)

// Behaviour controls how the fake bucket answers one request.
type Behaviour struct {
	Status      int    // non-200: answer with this status and an S3 error body
	S3Code      string // e.g. AccessDenied
	S3Message   string // e.g. "Request has expired"
	Header      []byte // first bytes of the file (default MP3)
	Size        int64  // total body size
	SendOnly    int64  // if >0 and < Size: send this many bytes then drop the connection
	ContentType string
	NoLength    bool // omit Content-Length (chunked)
	RedirectTo  string
}

// Partner is an httptest server whose behaviour can change per request.
type Partner struct {
	*httptest.Server
	Hits atomic.Int64
	// Next returns the behaviour for the n-th request (1-based).
	Next func(n int64) Behaviour
}

func NewPartner(next func(n int64) Behaviour) *Partner {
	p := &Partner{Next: next}
	p.Server = httptest.NewServer(http.HandlerFunc(p.serve))
	return p
}

func (p *Partner) serve(w http.ResponseWriter, r *http.Request) {
	b := p.Next(p.Hits.Add(1))
	if b.RedirectTo != "" {
		http.Redirect(w, r, b.RedirectTo, http.StatusFound)
		return
	}
	if b.Status != 0 && b.Status != http.StatusOK {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(b.Status)
		fmt.Fprintf(w, `<?xml version="1.0"?><Error><Code>%s</Code><Message>%s</Message></Error>`, b.S3Code, b.S3Message)
		return
	}
	if b.Header == nil {
		b.Header = MP3
	}
	if b.ContentType == "" {
		b.ContentType = "binary/octet-stream"
	}
	w.Header().Set("Content-Type", b.ContentType)
	if !b.NoLength {
		w.Header().Set("Content-Length", strconv.FormatInt(b.Size, 10))
	}
	w.WriteHeader(http.StatusOK)
	send := b.Size
	if b.SendOnly > 0 && b.SendOnly < b.Size {
		send = b.SendOnly
	}
	hdr := b.Header
	if int64(len(hdr)) > send {
		hdr = hdr[:send]
	}
	_, _ = w.Write(hdr)
	_, _ = io.CopyN(w, Pattern{}, send-int64(len(hdr)))
	if send < b.Size {
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			if c, _, err := hj.Hijack(); err == nil {
				_ = c.Close()
			}
		}
	}
}

// Pattern is an endless deterministic byte source.
type Pattern struct{}

func (Pattern) Read(b []byte) (int, error) {
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return len(b), nil
}
