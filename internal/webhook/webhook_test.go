package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const secret = "test-secret"

func TestValidSignature(t *testing.T) {
	order := "NC-ORD-20261127-0042"
	good := Sign(secret, order)
	cases := map[string]struct {
		order, header string
		want          bool
	}{
		"valid":                   {order, good, true},
		"valid, uppercase hex":    {order, strings.ToUpper(good), true},
		"signed with another key": {order, Sign("other", order), false},
		"signature of another id": {"NC-ORD-20261127-0043", good, false},
		"missing":                 {order, "", false},
		"not hex":                 {order, strings.Repeat("zz", 32), false},
		"truncated":               {order, good[:62], false},
	}
	for name, c := range cases {
		if got := ValidSignature(secret, c.order, c.header); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}

// fakeStore remembers order ids, like the primary key does.
type fakeStore struct {
	seen map[string]bool
	err  error
}

func (f *fakeStore) Insert(_ context.Context, id, _, _ string, _ time.Time) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	if f.seen[id] {
		return false, nil
	}
	f.seen[id] = true
	return true, nil
}

func payload() map[string]any {
	return map[string]any{
		"pharmacyOrderId":             "NC-ORD-20261127-0042",
		"status":                      "AUDIO_RECORDING_AVAILABLE",
		"recordingType":               "AUDIO",
		"recordingUrl":                "https://consult-recordings-prod.s3.ap-south-1.amazonaws.com/27-Nov-2026/x.mp3?X-Amz-Signature=abc",
		"recordingUrlExpiresAtMillis": time.Now().Add(time.Hour).UnixMilli(),
	}
}

func post(h http.Handler, p map[string]any, sig string) int {
	b, _ := json.Marshal(p)
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(b))
	if sig != "" {
		r.Header.Set("x-order-signature", sig)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

func newHandler(st Store) (*Handler, *int) {
	woken := 0
	return &Handler{
		Secret: secret, Store: st, Wake: func() { woken++ },
		AllowedHosts: []string{"consult-recordings-prod.s3.ap-south-1.amazonaws.com"},
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, &woken
}

func TestWebhook(t *testing.T) {
	st := &fakeStore{seen: map[string]bool{}}
	h, woken := newHandler(st)
	sig := Sign(secret, "NC-ORD-20261127-0042")

	if code := post(h, payload(), "bad"); code != 401 || len(st.seen) != 0 {
		t.Fatalf("bad signature: got %d, stored %d", code, len(st.seen))
	}
	if code := post(h, payload(), ""); code != 401 {
		t.Fatalf("missing signature: got %d", code)
	}
	if code := post(h, payload(), sig); code != 200 || *woken != 1 {
		t.Fatalf("first delivery: got %d, woken %d", code, *woken)
	}
	// Duplicate: still 200 (so the partner stops retrying), but nothing new.
	if code := post(h, payload(), sig); code != 200 || *woken != 1 || len(st.seen) != 1 {
		t.Fatalf("duplicate: got %d, woken %d, rows %d", code, *woken, len(st.seen))
	}
}

func TestWebhookRejectsBadPayloads(t *testing.T) {
	cases := map[string]func(map[string]any){
		"type doesn't match status": func(p map[string]any) { p["recordingType"] = "VIDEO" },
		"unknown status":            func(p map[string]any) { p["status"] = "CANCELLED" },
		"http link": func(p map[string]any) {
			p["recordingUrl"] = "http://consult-recordings-prod.s3.ap-south-1.amazonaws.com/x.mp3"
		},
		"link to another host": func(p map[string]any) { p["recordingUrl"] = "https://169.254.169.254/latest/meta-data" },
	}
	for name, change := range cases {
		p := payload()
		change(p)
		h, _ := newHandler(&fakeStore{seen: map[string]bool{}})
		if code := post(h, p, Sign(secret, "NC-ORD-20261127-0042")); code != 400 {
			t.Errorf("%s: got %d, want 400", name, code)
		}
	}
}

func TestWebhookDatabaseDownReturns503(t *testing.T) {
	h, woken := newHandler(&fakeStore{err: errors.New("connection refused")})
	if code := post(h, payload(), Sign(secret, "NC-ORD-20261127-0042")); code != 503 || *woken != 0 {
		t.Fatalf("got %d, woken %d; want 503 so the partner retries", code, *woken)
	}
}
