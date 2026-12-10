// Package webhook implements the partner-facing HTTP endpoint.
//
// The handler does as little as possible: verify, validate, persist, wake a
// worker, answer. All network I/O to the partner's bucket happens in the
// worker pool, so the partner always gets an answer in milliseconds.
package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/codesbykunal/s3upload/internal/metrics"
	"github.com/codesbykunal/s3upload/internal/recording"
)

// SignatureHeader is the header that carries the partner's HMAC.
const SignatureHeader = "x-order-signature"

// maxBodyBytes caps the request body. Real payloads are ~1.5 KB.
const maxBodyBytes = 64 << 10

// Store is the part of the persistence layer the handler needs.
type Store interface {
	Receive(ctx context.Context, ev recording.Event) (recording.ReceiveResult, error)
}

type Handler struct {
	Secrets      []string
	Policy       HostPolicy
	Store        Store
	Notify       func() // wakes the worker pool; may be nil
	ExpirySafety time.Duration
	Timeout      time.Duration // budget for the DB write
	Log          *slog.Logger
	Now          func() time.Time
}

type response struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now
	if h.Now != nil {
		now = h.Now
	}
	log := h.Log
	if log == nil {
		log = slog.Default()
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			h.reply(w, http.StatusRequestEntityTooLarge, "rejected", "body too large")
			return
		}
		h.reply(w, http.StatusBadRequest, "rejected", "could not read body")
		return
	}

	var p Payload
	if err := json.Unmarshal(body, &p); err != nil {
		metrics.Webhooks.WithLabelValues("bad_json").Inc()
		h.reply(w, http.StatusBadRequest, "rejected", "invalid JSON")
		return
	}

	// Authenticate before doing anything else with the payload. The error is
	// deliberately generic: no hint whether the header was missing or wrong.
	if !VerifySignature(h.Secrets, p.PharmacyOrderID, r.Header.Get(SignatureHeader)) {
		metrics.Webhooks.WithLabelValues("bad_signature").Inc()
		log.Warn("webhook signature rejected", "remote", r.RemoteAddr,
			"has_header", r.Header.Get(SignatureHeader) != "")
		h.reply(w, http.StatusUnauthorized, "rejected", "unauthorized")
		return
	}

	log = log.With("pharmacy_order_id", p.PharmacyOrderID, "myrx_reference_id", p.MyrxReferenceID)

	ev, err := p.Validate(h.Policy, now(), h.ExpirySafety)
	if err != nil {
		metrics.Webhooks.WithLabelValues("invalid").Inc()
		log.Warn("webhook payload rejected", "err", err)
		h.reply(w, http.StatusBadRequest, "rejected", err.Error())
		return
	}

	ctx := r.Context()
	if h.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.Timeout)
		defer cancel()
	}
	res, err := h.Store.Receive(ctx, ev)
	if err != nil {
		// We could not durably record the event. Answer 5xx so the partner's
		// retries (5s/10s/15s) act as our buffer while the DB recovers.
		metrics.Webhooks.WithLabelValues("store_error").Inc()
		log.Error("webhook could not be persisted", "err", err)
		h.reply(w, http.StatusServiceUnavailable, "error", "temporarily unavailable")
		return
	}

	metrics.Webhooks.WithLabelValues(string(res)).Inc()
	switch res {
	case recording.ReceiveCreated, recording.ReceiveRefreshed:
		if ev.ExpiredOnArrival {
			metrics.Recordings.WithLabelValues("expired_on_arrival").Inc()
			log.Error("recording link already expired on arrival", "expires_at", ev.URLExpiresAt)
		} else {
			log.Info("recording queued", "result", res, "type", ev.Type, "expires_at", ev.URLExpiresAt)
			if h.Notify != nil {
				h.Notify()
			}
		}
	case recording.ReceiveConflict:
		// 2xx anyway: a retry would carry the same payload and conflict again.
		log.Error("webhook conflicts with existing recording; needs investigation", "type", ev.Type)
	default:
		log.Info("duplicate webhook ignored", "result", res)
	}
	h.reply(w, http.StatusOK, string(res), "")
}

func (h *Handler) reply(w http.ResponseWriter, code int, status, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(response{Status: status, Error: msg})
}
