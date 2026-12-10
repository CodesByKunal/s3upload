package transfer

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/codesbykunal/s3upload/internal/store"
)

// Two metrics: how recordings end up, and how long copies take.
var (
	finished = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "recordings_finished_total",
		Help: "Recordings by final status (STORED, FAILED, EXPIRED).",
	}, []string{"status"})
	copySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "recording_copy_seconds",
		Help:    "Time to copy one recording into our bucket.",
		Buckets: prometheus.ExponentialBuckets(0.1, 3, 10), // 0.1 s … ~33 min
	})
)

// Queue is what the workers need from the database.
type Queue interface {
	Claim(ctx context.Context, stale time.Duration) (*store.Job, []string, error)
	Stored(ctx context.Context, j *store.Job, size int64, key string) error
	Retry(ctx context.Context, j *store.Job, at time.Time, reason string) error
	GiveUp(ctx context.Context, j *store.Job, status, reason string) error
}

// Pool runs a fixed number of workers. Each one loops: claim a recording,
// copy it, record the result. The fixed number caps how many big files we
// move at once (memory and bandwidth), however many webhooks arrive together.
type Pool struct {
	Queue       Queue
	Uploader    Uploader
	Client      *http.Client
	Workers     int
	MaxAttempts int
	Timeout     time.Duration // max time for one copy
	Log         *slog.Logger

	wake chan struct{}
	once sync.Once
}

func (p *Pool) init() { p.once.Do(func() { p.wake = make(chan struct{}, p.Workers) }) }

// Wake lets an idle worker start right away instead of at its next poll.
func (p *Pool) Wake() {
	p.init()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Pool) Run(ctx context.Context) {
	p.init()
	var wg sync.WaitGroup
	for range p.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				// A claim is stale (worker crashed) once it's older than any
				// live copy could be.
				job, expired, err := p.Queue.Claim(ctx, p.Timeout+time.Minute)
				if err != nil && ctx.Err() == nil {
					p.Log.Error("could not claim work", "err", err)
				}
				for _, id := range expired {
					finished.WithLabelValues("EXPIRED").Inc()
					p.Log.Error("link expired before we could download it: → EXPIRED", "order", id)
				}
				if job == nil {
					select { // nothing to do: wait for a webhook or poll in 2 s
					case <-ctx.Done():
					case <-p.wake:
					case <-time.After(2 * time.Second):
					}
					continue
				}
				p.Process(ctx, job)
			}
		}()
	}
	wg.Wait()
}

// Process copies one claimed recording and writes down what happened.
func (p *Pool) Process(ctx context.Context, j *store.Job) {
	log := p.Log.With("order", j.OrderID, "attempt", j.Attempt)
	log.Info("claimed: RECEIVED → DOWNLOADING", "type", j.Type,
		"link_expires_in", time.Until(j.ExpiresAt).Round(time.Second).String())

	key := ObjectKey(j.OrderID, j.Type)
	cctx, cancel := context.WithTimeout(ctx, p.Timeout)
	start := time.Now()
	size, err := Copy(cctx, p.Client, p.Uploader, j.URL, key, j.Type)
	cancel()

	// Record the outcome even if we're shutting down.
	dbctx, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer done()

	if err == nil {
		copySeconds.Observe(time.Since(start).Seconds())
		finished.WithLabelValues("STORED").Inc()
		log.Info("stored: DOWNLOADING → STORED", "s3_key", key, "bytes", size,
			"took", time.Since(start).Round(time.Millisecond).String())
		p.save(log, p.Queue.Stored(dbctx, j, size, key))
		return
	}

	// Decide: give up, or try again later?
	status := ""
	switch {
	case errors.Is(err, ErrExpired):
		status = "EXPIRED"
	case errors.Is(err, ErrPermanent), j.Attempt >= p.MaxAttempts:
		status = "FAILED"
	}
	next := time.Now().Add(backoff(j.Attempt))
	if status == "" && next.After(j.ExpiresAt.Add(-store.ExpiryMargin)) {
		status = "EXPIRED" // the link would be dead before the retry
	}

	if status != "" {
		finished.WithLabelValues(status).Inc()
		log.Error("giving up: DOWNLOADING → "+status, "err", err)
		p.save(log, p.Queue.GiveUp(dbctx, j, status, err.Error()))
		return
	}
	log.Warn("copy failed: DOWNLOADING → RECEIVED, will retry", "err", err,
		"retry_in", time.Until(next).Round(100*time.Millisecond).String())
	p.save(log, p.Queue.Retry(dbctx, j, next, err.Error()))
}

func (p *Pool) save(log *slog.Logger, err error) {
	if err != nil {
		// The row stays DOWNLOADING and is picked up again once its claim
		// goes stale, so nothing is lost.
		log.Error("could not save result", "err", err)
	}
}

// backoff: 2 s, 4 s, 8 s … capped at 2 min, with random jitter so many
// failed downloads don't all retry at the same instant.
func backoff(attempt int) time.Duration {
	d := min(2*time.Second<<min(attempt-1, 10), 2*time.Minute)
	return d/2 + rand.N(d/2+1)
}
