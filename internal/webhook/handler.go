// Package webhook is the endpoint the partner calls.
//
// It does as little as possible so it can answer in milliseconds:
// check the signature, check the payload, save one row, wake a worker.
// The actual download happens later, in internal/transfer.
package webhook

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Payload is the JSON the partner sends (fields we don't need are ignored).
type Payload struct {
	PharmacyOrderID             string `json:"pharmacyOrderId"`
	Status                      string `json:"status"`
	RecordingType               string `json:"recordingType"`
	RecordingURL                string `json:"recordingUrl"`
	RecordingURLExpiresAtMillis int64  `json:"recordingUrlExpiresAtMillis"`
}

// Store saves a new recording. It returns false if the order already exists.
type Store interface {
	Insert(ctx context.Context, orderID, recType, url string, expiresAt time.Time) (bool, error)
}

type Handler struct {
	Secret       string
	AllowedHosts []string // partner's S3 host(s); the URL is not covered by the signature
	AllowHTTP    bool     // local development only
	Store        Store
	Wake         func() // tells a worker there's new work
	Log          *slog.Logger
}

var orderIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

var typeForStatus = map[string]string{
	"AUDIO_RECORDING_AVAILABLE": "AUDIO",
	"VIDEO_RECORDING_AVAILABLE": "VIDEO",
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	var p Payload
	if err != nil || json.Unmarshal(body, &p) != nil {
		reply(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	log := h.Log.With("order", p.PharmacyOrderID)

	// 1. Signature first. Nothing else happens for an unsigned request.
	if !ValidSignature(h.Secret, p.PharmacyOrderID, r.Header.Get("x-order-signature")) {
		log.Warn("webhook rejected: bad signature → 401")
		reply(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	// 2. Payload. These can't be fixed by a retry, so answer 400.
	if msg := h.validate(p); msg != "" {
		log.Warn("webhook rejected: " + msg + " → 400")
		reply(w, http.StatusBadRequest, msg)
		return
	}

	// 3. Save. The primary key on pharmacyOrderId makes duplicates a no-op.
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	created, err := h.Store.Insert(ctx, p.PharmacyOrderID, p.RecordingType, p.RecordingURL,
		time.UnixMilli(p.RecordingURLExpiresAtMillis))
	if err != nil {
		// Not saved: answer 5xx so the partner retries (at 5/10/15 s).
		log.Error("webhook not saved (database error) → 503", "err", err)
		reply(w, http.StatusServiceUnavailable, "try again")
		return
	}
	if !created {
		log.Info("duplicate webhook, already have it → 200", "took", time.Since(start).String())
		reply(w, http.StatusOK, "duplicate")
		return
	}

	// 4. Wake a worker and answer. No downloading in the request.
	h.Wake()
	log.Info("webhook accepted: saved as RECEIVED → 200", "type", p.RecordingType, "took", time.Since(start).String())
	reply(w, http.StatusOK, "accepted")
}

func (h *Handler) validate(p Payload) string {
	if !orderIDPattern.MatchString(p.PharmacyOrderID) {
		return "bad pharmacyOrderId"
	}
	if typ, ok := typeForStatus[p.Status]; !ok || typ != p.RecordingType {
		return "status and recordingType don't match"
	}
	u, err := url.Parse(p.RecordingURL)
	if err != nil || !(u.Scheme == "https" || (u.Scheme == "http" && h.AllowHTTP)) {
		return "recordingUrl must be https"
	}
	if !slices.Contains(h.AllowedHosts, strings.ToLower(u.Host)) {
		return "recordingUrl host not allowed"
	}
	if p.RecordingURLExpiresAtMillis <= 0 {
		return "missing recordingUrlExpiresAtMillis"
	}
	return ""
}

func reply(w http.ResponseWriter, code int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
}
