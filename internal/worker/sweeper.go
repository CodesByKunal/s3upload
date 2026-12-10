package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/codesbykunal/s3upload/internal/metrics"
	"github.com/codesbykunal/s3upload/internal/recording"
	"github.com/codesbykunal/s3upload/internal/store"
)

// SweepStore is what the sweeper needs.
type SweepStore interface {
	ReclaimStale(ctx context.Context) (int64, error)
	ExpireOverdue(ctx context.Context, safety time.Duration) (int64, error)
	Stats(ctx context.Context) (store.Stats, error)
}

// Sweeper periodically
//   - returns DOWNLOADING rows with an expired lease (crashed worker) to the queue,
//   - marks queued rows whose link has expired as EXPIRED,
//   - refreshes queue-health gauges.
type Sweeper struct {
	Store    SweepStore
	Interval time.Duration
	Safety   time.Duration
	Log      *slog.Logger
	OnWork   func() // called when rows were reclaimed, to wake the pool
}

func (s *Sweeper) Run(ctx context.Context) {
	t := time.NewTicker(s.Interval)
	defer t.Stop()
	for {
		s.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Sweeper) Sweep(ctx context.Context) {
	log := s.Log
	if log == nil {
		log = slog.Default()
	}
	if n, err := s.Store.ReclaimStale(ctx); err != nil {
		log.Error("reclaiming stale leases failed", "err", err)
	} else if n > 0 {
		metrics.Recordings.WithLabelValues("lease_reclaimed").Add(float64(n))
		log.Warn("reclaimed stale downloads", "count", n)
		if s.OnWork != nil {
			s.OnWork()
		}
	}
	if n, err := s.Store.ExpireOverdue(ctx, s.Safety); err != nil {
		log.Error("expiring overdue recordings failed", "err", err)
	} else if n > 0 {
		metrics.Recordings.WithLabelValues("expired").Add(float64(n))
		log.Error("recordings expired before they could be downloaded", "count", n)
	}
	st, err := s.Store.Stats(ctx)
	if err != nil {
		log.Error("collecting stats failed", "err", err)
		return
	}
	for _, status := range []recording.Status{recording.StatusReceived, recording.StatusDownloading,
		recording.StatusStored, recording.StatusFailed, recording.StatusExpired} {
		metrics.ByStatus.WithLabelValues(string(status)).Set(float64(st.ByStatus[status]))
	}
	metrics.OldestPendingSeconds.Set(st.OldestPending.Seconds())
	if st.HasPendingWithExpiry {
		metrics.MinTimeToExpirySeconds.Set(st.MinTimeToExpiry.Seconds())
	} else {
		metrics.MinTimeToExpirySeconds.Set(3600)
	}
}
