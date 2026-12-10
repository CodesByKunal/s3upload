// Command server runs the consultation-recording webhook, the transfer
// workers and the sweeper in one process. Run more replicas to scale; they
// coordinate through Postgres.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/codesbykunal/s3upload/internal/config"
	"github.com/codesbykunal/s3upload/internal/fetch"
	"github.com/codesbykunal/s3upload/internal/storage"
	"github.com/codesbykunal/s3upload/internal/store"
	"github.com/codesbykunal/s3upload/internal/webhook"
	"github.com/codesbykunal/s3upload/internal/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := connect(ctx, log, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.S3Region))
	if err != nil {
		return err
	}
	s3c := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.S3Endpoint != "" {
			o.BaseEndpoint = &cfg.S3Endpoint
		}
		o.UsePathStyle = cfg.S3PathStyle
	})
	uploader := storage.NewS3(s3c, storage.S3Options{
		Bucket: cfg.S3Bucket, SSE: cfg.S3SSE, KMSKeyID: cfg.S3KMSKeyID,
		PartSize: cfg.S3PartSize, Concurrency: cfg.S3PartParallel,
	})

	policy := webhook.HostPolicy{Allowed: cfg.AllowedRecordingHosts, AllowInsecure: cfg.AllowInsecureHTTP}
	pool := &worker.Pool{
		Cfg: worker.Config{
			Workers: cfg.Workers, PollInterval: cfg.PollInterval,
			LeaseDuration: cfg.LeaseDuration, HeartbeatInterval: cfg.HeartbeatInterval,
			MaxAttempts: cfg.MaxAttempts, BackoffBase: cfg.BackoffBase, BackoffMax: cfg.BackoffMax,
			ExpirySafety: cfg.ExpirySafety, DownloadTimeout: cfg.DownloadTimeout,
			MaxAudioBytes: cfg.MaxAudioBytes, MaxVideoBytes: cfg.MaxVideoBytes,
			KeyPrefix: cfg.S3KeyPrefix,
		},
		Store:    db,
		Fetcher:  &fetch.Fetcher{Client: fetch.NewHTTPClient(), Policy: policy},
		Uploader: uploader,
		Log:      log.With("component", "worker"),
	}
	sweeper := &worker.Sweeper{
		Store: db, Interval: cfg.SweepInterval, Safety: cfg.ExpirySafety,
		Log: log.With("component", "sweeper"), OnWork: pool.Notify,
	}

	// Public listener: only the webhook and a liveness probe.
	public := http.NewServeMux()
	public.Handle("POST /webhooks/consultation-recordings", &webhook.Handler{
		Secrets: cfg.WebhookSecrets, Policy: policy, Store: db, Notify: pool.Notify,
		ExpirySafety: cfg.ExpirySafety, Timeout: 3 * time.Second,
		Log: log.With("component", "webhook"),
	})
	public.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	// Internal listener: metrics, readiness and a status lookup. Never
	// expose this one to the internet.
	admin := http.NewServeMux()
	admin.Handle("GET /metrics", promhttp.Handler())
	admin.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		c, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(c); err != nil {
			http.Error(w, "db unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	admin.HandleFunc("GET /recordings/{pharmacyOrderId}", func(w http.ResponseWriter, r *http.Request) {
		rec, err := db.Get(r.Context(), r.PathValue("pharmacyOrderId"))
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		} else if err != nil {
			http.Error(w, "error", http.StatusInternalServerError)
			return
		}
		rec.SourceURL = "" // never echo the pre-signed link
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rec)
	})

	servers := []*http.Server{
		{Addr: cfg.HTTPAddr, Handler: public, ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second},
		{Addr: envOr("ADMIN_ADDR", ":9090"), Handler: admin, ReadHeaderTimeout: 5 * time.Second},
	}

	var wg sync.WaitGroup
	errc := make(chan error, len(servers))
	for _, s := range servers {
		wg.Add(1)
		go func(s *http.Server) {
			defer wg.Done()
			log.Info("listening", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}(s)
	}
	wg.Add(2)
	go func() { defer wg.Done(); pool.Run(ctx) }()
	go func() { defer wg.Done(); sweeper.Run(ctx) }()

	select {
	case <-ctx.Done():
	case err = <-errc:
		stop()
	}
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(sctx)
	}
	wg.Wait()
	return err
}

// connect retries for a while so the service survives starting before
// Postgres in docker-compose.
func connect(ctx context.Context, log *slog.Logger, url string) (*store.Postgres, error) {
	db, err := store.Open(ctx, url)
	if err != nil {
		return nil, err
	}
	for i := 0; ; i++ {
		c, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = db.Ping(c)
		cancel()
		if err == nil {
			return db, nil
		}
		if i == 30 || ctx.Err() != nil {
			db.Close()
			return nil, err
		}
		log.Warn("waiting for database", "err", err)
		time.Sleep(time.Second)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
