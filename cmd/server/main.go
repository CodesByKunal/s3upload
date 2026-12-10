// Command server runs the webhook endpoint and the download workers.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/codesbykunal/s3upload/internal/store"
	"github.com/codesbykunal/s3upload/internal/transfer"
	"github.com/codesbykunal/s3upload/internal/webhook"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, must("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.DB.Close()

	// S3 client. S3_ENDPOINT is only set locally (LocalStack).
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(env("AWS_REGION", "ap-south-1")))
	if err != nil {
		return err
	}
	s3c := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if ep := os.Getenv("S3_ENDPOINT"); ep != "" {
			o.BaseEndpoint, o.UsePathStyle = &ep, true
		}
	})

	timeout, _ := time.ParseDuration(env("DOWNLOAD_TIMEOUT", "30m"))
	workers, _ := strconv.Atoi(env("WORKERS", "4"))
	pool := &transfer.Pool{
		Queue:    db,
		Uploader: transfer.NewS3(s3c, must("S3_BUCKET"), env("S3_ENCRYPT", "true") == "true"),
		// No overall client timeout (big files take minutes; the per-copy
		// context limits that). Redirects are refused so the partner URL
		// can't bounce us to some other host.
		Client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects not allowed")
		}},
		Workers:     workers,
		MaxAttempts: 8,
		Timeout:     timeout,
		Log:         log.With("component", "worker"),
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/consultation-recordings", &webhook.Handler{
		Secret:       must("WEBHOOK_SECRET"),
		AllowedHosts: strings.Split(strings.ToLower(env("ALLOWED_RECORDING_HOSTS", "consult-recordings-prod.s3.ap-south-1.amazonaws.com")), ","),
		AllowHTTP:    env("ALLOW_HTTP", "false") == "true",
		Store:        db,
		Wake:         pool.Wake,
		Log:          log.With("component", "webhook"),
	})
	mux.Handle("GET /metrics", promhttp.Handler())

	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	workersDone := make(chan struct{})
	go func() { pool.Run(ctx); close(workersDone) }()

	log.Info("listening on :8080", "workers", workers)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-workersDone // let in-flight copies record their result
	return nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func must(k string) string {
	v := os.Getenv(k)
	if v == "" {
		slog.Error("missing required environment variable", "name", k)
		os.Exit(1)
	}
	return v
}
