// Package worker copies queued recordings from the partner into our bucket.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/codesbykunal/s3upload/internal/fetch"
	"github.com/codesbykunal/s3upload/internal/metrics"
	"github.com/codesbykunal/s3upload/internal/recording"
	"github.com/codesbykunal/s3upload/internal/storage"
)

// Store is the queue/state API the workers need.
type Store interface {
	Claim(ctx context.Context, n int, lease, safety time.Duration) ([]recording.Recording, error)
	Heartbeat(ctx context.Context, id int64, attempt int, lease time.Duration) (bool, error)
	MarkStored(ctx context.Context, id int64, attempt int, o recording.StoredObject) (bool, error)
	MarkRetry(ctx context.Context, id int64, attempt int, nextAt time.Time, msg string) (bool, error)
	MarkTerminal(ctx context.Context, id int64, attempt int, status recording.Status, msg string) (bool, error)
}

// Opener opens a download stream (implemented by *fetch.Fetcher).
type Opener interface {
	Open(ctx context.Context, rec recording.Recording, maxBytes int64) (*fetch.Download, error)
}

type Config struct {
	Workers           int
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	MaxAttempts       int
	BackoffBase       time.Duration
	BackoffMax        time.Duration
	ExpirySafety      time.Duration
	DownloadTimeout   time.Duration
	MaxAudioBytes     int64
	MaxVideoBytes     int64
	KeyPrefix         string
}

// Pool claims work from the store and runs at most cfg.Workers transfers at
// a time in this process. Several processes can run side by side; the store's
// SKIP LOCKED claim keeps them from picking the same recording.
type Pool struct {
	Cfg      Config
	Store    Store
	Fetcher  Opener
	Uploader storage.Uploader
	Log      *slog.Logger
	Now      func() time.Time

	wake chan struct{}
	once sync.Once
}

func (p *Pool) init() {
	p.once.Do(func() {
		p.wake = make(chan struct{}, 1)
		if p.Log == nil {
			p.Log = slog.Default()
		}
		if p.Now == nil {
			p.Now = time.Now
		}
	})
}

// Notify wakes the dispatcher so a fresh webhook is picked up immediately
// instead of at the next poll. It never blocks.
func (p *Pool) Notify() {
	p.init()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Run dispatches work until ctx is cancelled, then waits for in-flight
// transfers to finish (they are cancelled too and requeued for immediate
// retry, so another instance can take over without waiting for the lease).
func (p *Pool) Run(ctx context.Context) {
	p.init()
	sem := make(chan struct{}, p.Cfg.Workers)
	var wg sync.WaitGroup
	defer wg.Wait()

	t := time.NewTicker(p.Cfg.PollInterval)
	defer t.Stop()
	for {
		// Only claim as many rows as we have free slots, so nothing we
		// claim sits waiting while its lease and link tick away.
		free := cap(sem) - len(sem)
		if free > 0 {
			recs, err := p.Store.Claim(ctx, free, p.Cfg.LeaseDuration, p.Cfg.ExpirySafety)
			if err != nil && ctx.Err() == nil {
				p.Log.Error("claiming work failed", "err", err)
			}
			for _, rec := range recs {
				sem <- struct{}{}
				wg.Add(1)
				go func(rec recording.Recording) {
					defer func() { <-sem; wg.Done(); p.Notify() }()
					p.Process(ctx, rec)
				}(rec)
			}
			if len(recs) == free {
				continue // there may be more due work; look again right away
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-p.wake:
		}
	}
}

// Process runs one claimed recording to its next state. It is exported for
// tests and never returns an error: every outcome is written to the store.
func (p *Pool) Process(ctx context.Context, rec recording.Recording) {
	p.init()
	log := p.Log.With("pharmacy_order_id", rec.PharmacyOrderID, "type", rec.Type, "attempt", rec.Attempts)
	metrics.InFlight.Inc()
	defer metrics.InFlight.Dec()

	tctx, cancel := context.WithTimeout(ctx, p.Cfg.DownloadTimeout)
	defer cancel()

	// Keep the lease alive while a long transfer runs. If we lose it, stop:
	// someone else owns the row now.
	var leaseLost bool
	var hbMu sync.Mutex
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(p.Cfg.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-tctx.Done():
				return
			case <-t.C:
				ok, err := p.Store.Heartbeat(tctx, rec.ID, rec.Attempts, p.Cfg.LeaseDuration)
				if err != nil {
					log.Warn("lease heartbeat failed", "err", err)
					continue
				}
				if !ok {
					hbMu.Lock()
					leaseLost = true
					hbMu.Unlock()
					log.Warn("lease lost; abandoning transfer")
					cancel()
					return
				}
			}
		}
	}()

	start := p.Now()
	obj, err := p.transfer(tctx, rec)
	cancel()
	<-hbDone

	hbMu.Lock()
	lost := leaseLost
	hbMu.Unlock()
	if lost {
		return
	}

	// Write the outcome even if the parent context is shutting down.
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer wcancel()

	if err == nil {
		ok, serr := p.Store.MarkStored(wctx, rec.ID, rec.Attempts, obj)
		switch {
		case serr != nil:
			// The object is in S3 but we couldn't record it. The lease will
			// expire and the next attempt overwrites the same key: no
			// duplicate storage, just a wasted transfer.
			log.Error("stored object but failed to record it", "err", serr, "key", obj.Key)
		case !ok:
			log.Warn("stored object but lease was lost", "key", obj.Key)
		default:
			metrics.Recordings.WithLabelValues("stored").Inc()
			metrics.TransferBytes.WithLabelValues(string(rec.Type)).Add(float64(obj.SizeBytes))
			metrics.TransferSeconds.WithLabelValues(string(rec.Type)).Observe(p.Now().Sub(start).Seconds())
			log.Info("recording stored", "key", obj.Key, "bytes", obj.SizeBytes, "sha256", obj.SHA256,
				"duration", p.Now().Sub(start).Round(time.Millisecond))
		}
		return
	}

	p.fail(wctx, log, rec, err, ctx.Err() != nil)
}

func (p *Pool) fail(ctx context.Context, log *slog.Logger, rec recording.Recording, err error, shuttingDown bool) {
	kind := fetch.Classify(err)
	msg := err.Error()
	now := p.Now()

	var status recording.Status
	var nextAt time.Time
	switch {
	case shuttingDown:
		// Not the recording's fault: hand it back for immediate pickup by
		// another instance. (The attempt still counts, because attempts is
		// the fencing token; MaxAttempts leaves room for a few deploys.)
		nextAt = now
	case kind == fetch.Permanent:
		status = recording.StatusFailed
	case kind == fetch.Expired:
		status = recording.StatusExpired
	case rec.Attempts >= p.Cfg.MaxAttempts:
		status, msg = recording.StatusFailed, fmt.Sprintf("gave up after %d attempts: %s", rec.Attempts, msg)
	default:
		nextAt = now.Add(Backoff(rec.Attempts, p.Cfg.BackoffBase, p.Cfg.BackoffMax))
		// A retry that would start after the link dies is pointless.
		if !nextAt.Add(p.Cfg.ExpirySafety).Before(rec.URLExpiresAt) {
			status, msg = recording.StatusExpired, "link expires before the next retry; last error: "+msg
		}
	}

	var ok bool
	var serr error
	if status == "" {
		ok, serr = p.Store.MarkRetry(ctx, rec.ID, rec.Attempts, nextAt, msg)
		if ok {
			metrics.Recordings.WithLabelValues("retry").Inc()
			log.Warn("transfer failed; will retry", "err", msg, "next_attempt_at", nextAt)
		}
	} else {
		ok, serr = p.Store.MarkTerminal(ctx, rec.ID, rec.Attempts, status, msg)
		if ok {
			metrics.Recordings.WithLabelValues(strings.ToLower(string(status))).Inc()
			// ERROR level: these page someone. Only the partner can re-issue
			// the link, and they delete recordings after 7 days.
			log.Error("recording could not be stored", "status", status, "err", msg)
		}
	}
	if serr != nil {
		log.Error("failed to record transfer outcome; lease will expire and the row will be retried", "err", serr)
	} else if !ok {
		log.Warn("transfer outcome dropped: lease was lost")
	}
}

// transfer streams the recording from the partner straight into S3.
func (p *Pool) transfer(ctx context.Context, rec recording.Recording) (recording.StoredObject, error) {
	max := p.Cfg.MaxAudioBytes
	if rec.Type == recording.TypeVideo {
		max = p.Cfg.MaxVideoBytes
	}
	dl, err := p.Fetcher.Open(ctx, rec, max)
	if err != nil {
		return recording.StoredObject{}, err
	}
	defer dl.Close()

	key := ObjectKey(p.Cfg.KeyPrefix, rec)
	err = p.Uploader.Upload(ctx, storage.Object{
		Key:         key,
		Body:        dl,
		ContentType: dl.ContentType,
		Metadata: map[string]string{
			"pharmacy-order-id": rec.PharmacyOrderID,
			"myrx-reference-id": rec.MyrxReferenceID,
			"recording-type":    string(rec.Type),
			"source-path":       rec.SourcePath,
		},
	})
	// The body's own classified error is the real cause; the uploader may
	// have wrapped or replaced it.
	if derr := dl.Err(); derr != nil {
		return recording.StoredObject{}, derr
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return recording.StoredObject{}, &fetch.Error{Kind: fetch.Transient, Msg: "transfer cancelled or timed out", Err: err}
		}
		return recording.StoredObject{}, &fetch.Error{Kind: fetch.Transient, Msg: "upload to S3 failed", Err: err}
	}
	// The uploader stops at io.EOF, which Download only returns after the
	// byte count matched Content-Length. Double-check anyway.
	if dl.ContentLength >= 0 && dl.BytesRead() != dl.ContentLength {
		return recording.StoredObject{}, &fetch.Error{Kind: fetch.Transient,
			Msg: fmt.Sprintf("partial download: got %d of %d bytes", dl.BytesRead(), dl.ContentLength)}
	}
	return recording.StoredObject{
		Bucket:      p.Uploader.Bucket(),
		Key:         key,
		SizeBytes:   dl.BytesRead(),
		ContentType: dl.ContentType,
		SHA256:      dl.SHA256(),
	}, nil
}

var safeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,200}$`)

// ObjectKey is deterministic per consultation, e.g.
// consultations/NC-ORD-20261127-0042/audio/76b39117-...-fb75ae24225c.mp3.
// Because it is deterministic, a retry or a racing worker overwrites the same
// object instead of creating a second copy.
func ObjectKey(prefix string, rec recording.Recording) string {
	name := path.Base(rec.SourcePath)
	if !safeName.MatchString(name) {
		name = "recording" + map[recording.Type]string{recording.TypeAudio: ".mp3", recording.TypeVideo: ".mp4"}[rec.Type]
	}
	return path.Join(prefix, rec.PharmacyOrderID, strings.ToLower(string(rec.Type)), name)
}

// Backoff returns an exponential delay with "equal jitter": half fixed, half
// random, so retries from a burst of failures spread out but never collapse
// to ~0.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base << min(attempt-1, 20)
	if d > max || d <= 0 {
		d = max
	}
	half := d / 2
	return half + rand.N(half+1)
}
