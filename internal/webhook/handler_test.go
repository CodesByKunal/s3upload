package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codesbykunal/s3upload/internal/recording"
)

const testSecret = "test-secret"

var now = time.UnixMilli(1795756539655) // matches the PDF's updateTimeMillis

type fakeStore struct {
	mu     sync.Mutex
	events []recording.Event
	result recording.ReceiveResult
	err    error
}

func (f *fakeStore) Receive(_ context.Context, ev recording.Event) (recording.ReceiveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, ev)
	if f.err != nil {
		return "", f.err
	}
	if f.result == "" {
		return recording.ReceiveCreated, nil
	}
	return f.result, nil
}

func audioPayload() map[string]any {
	return map[string]any{
		"pharmacyOrderId":             "NC-ORD-20261127-0042",
		"myrxReferenceId":             "7a43b293-5c1e-47ab-be42-e015fce4d142",
		"status":                      "AUDIO_RECORDING_AVAILABLE",
		"reason":                      nil,
		"orderCancelCode":             nil,
		"updateTimeMillis":            1795756539655,
		"doctor":                      nil,
		"callerId":                    nil,
		"maxHoldThresholdReached":     nil,
		"recordingType":               "AUDIO",
		"recordingPath":               "27-Nov-2026/76b39117-9d2a-4865-a72c-fb75ae24225c.mp3",
		"recordingUrl":                "https://consult-recordings-prod.s3.ap-south-1.amazonaws.com/27-Nov-2026/76b39117-9d2a-4865-a72c-fb75ae24225c.mp3?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=3600&X-Amz-Signature=5f2c",
		"recordingUrlExpiresAtMillis": 1795760139655,
	}
}

func newHandler(st Store) (*Handler, *int) {
	notified := 0
	return &Handler{
		Secrets:      []string{testSecret},
		Policy:       HostPolicy{Allowed: []string{"consult-recordings-prod.s3.ap-south-1.amazonaws.com"}},
		Store:        st,
		Notify:       func() { notified++ },
		ExpirySafety: 30 * time.Second,
		Now:          func() time.Time { return now },
	}, &notified
}

func send(h http.Handler, body any, sig string) *httptest.ResponseRecorder {
	var b []byte
	switch v := body.(type) {
	case []byte:
		b = v
	default:
		b, _ = json.Marshal(v)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/consultation-recordings", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set(SignatureHeader, sig)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHandlerAcceptsValidWebhook(t *testing.T) {
	st := &fakeStore{}
	h, notified := newHandler(st)
	rec := send(h, audioPayload(), Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d, body = %s", rec.Code, rec.Body)
	}
	if len(st.events) != 1 || *notified != 1 {
		t.Fatalf("events=%d notified=%d, want 1/1", len(st.events), *notified)
	}
	ev := st.events[0]
	if ev.Type != recording.TypeAudio || ev.PharmacyOrderID != "NC-ORD-20261127-0042" || ev.ExpiredOnArrival {
		t.Fatalf("unexpected event %+v", ev)
	}
	if !ev.URLExpiresAt.Equal(time.UnixMilli(1795760139655)) {
		t.Fatalf("expiry = %v", ev.URLExpiresAt)
	}
}

func TestHandlerRejectsBadSignatureWithoutTouchingStore(t *testing.T) {
	for name, sig := range map[string]string{
		"missing":      "",
		"wrong secret": Sign("nope", "NC-ORD-20261127-0042"),
		"other order":  Sign(testSecret, "NC-ORD-20261127-0043"),
		"garbage":      "not-a-signature",
	} {
		t.Run(name, func(t *testing.T) {
			st := &fakeStore{}
			h, _ := newHandler(st)
			rec := send(h, audioPayload(), sig)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("code = %d, want 401", rec.Code)
			}
			if strings.Contains(rec.Body.String(), "secret") || strings.Contains(rec.Body.String(), "mismatch") {
				t.Fatalf("error leaks detail: %s", rec.Body)
			}
			if len(st.events) != 0 {
				t.Fatal("store must not be called for unauthenticated requests")
			}
		})
	}
}

func TestHandlerSignatureCoversOrderIDNotBody(t *testing.T) {
	// The partner only signs pharmacyOrderId, so a tampered URL keeps a valid
	// signature. The host allow-list is what stops it.
	p := audioPayload()
	p["recordingUrl"] = "https://169.254.169.254/latest/meta-data/x.mp3"
	h, _ := newHandler(&fakeStore{})
	rec := send(h, p, Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code = %d, want 400", rec.Code)
	}
}

func TestHandlerRejectsInvalidPayloads(t *testing.T) {
	cases := map[string]func(p map[string]any){
		"unknown status":         func(p map[string]any) { p["status"] = "CONSULTATION_CANCELLED" },
		"type mismatches status": func(p map[string]any) { p["recordingType"] = "VIDEO" },
		"plain http": func(p map[string]any) {
			p["recordingUrl"] = "http://consult-recordings-prod.s3.ap-south-1.amazonaws.com/a.mp3"
		},
		"foreign host": func(p map[string]any) { p["recordingUrl"] = "https://evil.example.com/a.mp3" },
		"look-alike host": func(p map[string]any) {
			p["recordingUrl"] = "https://consult-recordings-prod.s3.ap-south-1.amazonaws.com.evil.com/a.mp3"
		},
		"credentials in url": func(p map[string]any) {
			p["recordingUrl"] = "https://u:p@consult-recordings-prod.s3.ap-south-1.amazonaws.com/a.mp3"
		},
		"missing url":         func(p map[string]any) { delete(p, "recordingUrl") },
		"missing expiry":      func(p map[string]any) { delete(p, "recordingUrlExpiresAtMillis") },
		"wrong extension":     func(p map[string]any) { p["recordingPath"] = "27-Nov-2026/x.exe" },
		"order id with slash": func(p map[string]any) { p["pharmacyOrderId"] = "../../etc" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := audioPayload()
			mutate(p)
			st := &fakeStore{}
			h, _ := newHandler(st)
			id, _ := p["pharmacyOrderId"].(string)
			rec := send(h, p, Sign(testSecret, id))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("code = %d, want 400 (body %s)", rec.Code, rec.Body)
			}
			if len(st.events) != 0 {
				t.Fatal("invalid payload reached the store")
			}
		})
	}
}

func TestHandlerMalformedJSONAndOversizedBody(t *testing.T) {
	h, _ := newHandler(&fakeStore{})
	if rec := send(h, []byte("{not json"), "x"); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad json: code = %d", rec.Code)
	}
	big := []byte(`{"pharmacyOrderId":"` + strings.Repeat("a", 100<<10) + `"}`)
	if rec := send(h, big, "x"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("big body: code = %d", rec.Code)
	}
}

func TestHandlerDuplicateIsAcknowledgedWithoutWakingWorkers(t *testing.T) {
	st := &fakeStore{result: recording.ReceiveDuplicate}
	h, notified := newHandler(st)
	rec := send(h, audioPayload(), Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "duplicate") {
		t.Fatalf("code = %d body = %s", rec.Code, rec.Body)
	}
	if *notified != 0 {
		t.Fatal("duplicate should not wake workers")
	}
}

func TestHandlerConflictIsAcknowledged(t *testing.T) {
	h, _ := newHandler(&fakeStore{result: recording.ReceiveConflict})
	rec := send(h, audioPayload(), Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d; a conflicting retry can never succeed, so don't invite retries", rec.Code)
	}
}

func TestHandlerStoreDownReturns503(t *testing.T) {
	h, notified := newHandler(&fakeStore{err: errors.New("connection refused")})
	rec := send(h, audioPayload(), Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code = %d, want 503 so the partner retries", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Fatal("internal error leaked to caller")
	}
	if *notified != 0 {
		t.Fatal("must not wake workers for an unsaved event")
	}
}

func TestHandlerExpiredOnArrival(t *testing.T) {
	st := &fakeStore{}
	h, notified := newHandler(st)
	h.Now = func() time.Time { return time.UnixMilli(1795760139655).Add(-10 * time.Second) } // inside safety margin
	rec := send(h, audioPayload(), Sign(testSecret, "NC-ORD-20261127-0042"))
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d; retries cannot revive the link, so answer 2xx", rec.Code)
	}
	if len(st.events) != 1 || !st.events[0].ExpiredOnArrival {
		t.Fatalf("event should be recorded as expired on arrival: %+v", st.events)
	}
	if *notified != 0 {
		t.Fatal("expired recordings should not wake workers")
	}
}

func TestHostPolicy(t *testing.T) {
	p := HostPolicy{Allowed: []string{"bucket.s3.ap-south-1.amazonaws.com", ".partner-cdn.example", "localhost:9100"}}
	ok := []string{
		"https://bucket.s3.ap-south-1.amazonaws.com/a.mp3",
		"https://BUCKET.s3.ap-south-1.amazonaws.com/a.mp3",
		"https://eu.partner-cdn.example/a.mp3",
		"https://localhost:9100/a.mp3",
	}
	bad := []string{
		"https://bucket.s3.ap-south-1.amazonaws.com:8443/a.mp3", // unexpected port
		"https://other.s3.ap-south-1.amazonaws.com/a.mp3",
		"https://partner-cdn.example.evil.com/a.mp3",
		"https://localhost/a.mp3",
		"ftp://bucket.s3.ap-south-1.amazonaws.com/a.mp3",
		"http://localhost:9100/a.mp3", // http needs AllowInsecure
	}
	for _, u := range ok {
		if _, err := p.Check(u); err != nil {
			t.Errorf("%s: unexpected error %v", u, err)
		}
	}
	for _, u := range bad {
		if _, err := p.Check(u); err == nil {
			t.Errorf("%s: expected rejection", u)
		}
	}
	p.AllowInsecure = true
	if _, err := p.Check("http://localhost:9100/a.mp3"); err != nil {
		t.Errorf("http rejected with AllowInsecure: %v", err)
	}
}
