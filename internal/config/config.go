// Package config loads service configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr string

	// WebhookSecrets holds one or more shared HMAC secrets. More than one is
	// accepted so the secret can be rotated without downtime.
	WebhookSecrets []string

	DatabaseURL string

	S3Bucket       string
	S3Region       string
	S3Endpoint     string // set for LocalStack / MinIO
	S3PathStyle    bool
	S3SSE          string // "AES256", "aws:kms" or "" (none, e.g. local MinIO)
	S3KMSKeyID     string
	S3KeyPrefix    string
	S3PartSize     int64
	S3PartParallel int

	// AllowedRecordingHosts is the SSRF allow-list for recordingUrl hosts
	// (host or host:port, exact match, case-insensitive). A leading "." means
	// "this domain and any subdomain".
	AllowedRecordingHosts []string
	AllowInsecureHTTP     bool // local development only

	Workers           int
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	SweepInterval     time.Duration
	MaxAttempts       int
	BackoffBase       time.Duration
	BackoffMax        time.Duration
	ExpirySafety      time.Duration
	DownloadTimeout   time.Duration
	MaxAudioBytes     int64
	MaxVideoBytes     int64
}

func Load() (Config, error) {
	c := Config{
		HTTPAddr:              env("HTTP_ADDR", ":8080"),
		WebhookSecrets:        list(env("WEBHOOK_SECRETS", os.Getenv("WEBHOOK_SECRET"))),
		DatabaseURL:           env("DATABASE_URL", ""),
		S3Bucket:              env("S3_BUCKET", ""),
		S3Region:              env("AWS_REGION", "ap-south-1"),
		S3Endpoint:            env("S3_ENDPOINT", ""),
		S3PathStyle:           boolean("S3_PATH_STYLE", false),
		S3SSE:                 env("S3_SSE", "aws:kms"),
		S3KMSKeyID:            env("S3_KMS_KEY_ID", ""),
		S3KeyPrefix:           env("S3_KEY_PREFIX", "consultations"),
		S3PartSize:            int64(integer("S3_PART_SIZE_MB", 16)) << 20,
		S3PartParallel:        integer("S3_PART_CONCURRENCY", 4),
		AllowedRecordingHosts: list(env("ALLOWED_RECORDING_HOSTS", "consult-recordings-prod.s3.ap-south-1.amazonaws.com")),
		AllowInsecureHTTP:     boolean("ALLOW_INSECURE_HTTP", false),
		Workers:               integer("WORKERS", 4),
		PollInterval:          duration("POLL_INTERVAL", 2*time.Second),
		LeaseDuration:         duration("LEASE_DURATION", 2*time.Minute),
		HeartbeatInterval:     duration("HEARTBEAT_INTERVAL", 30*time.Second),
		SweepInterval:         duration("SWEEP_INTERVAL", 30*time.Second),
		MaxAttempts:           integer("MAX_ATTEMPTS", 8),
		BackoffBase:           duration("BACKOFF_BASE", 2*time.Second),
		BackoffMax:            duration("BACKOFF_MAX", 2*time.Minute),
		ExpirySafety:          duration("EXPIRY_SAFETY_MARGIN", 30*time.Second),
		DownloadTimeout:       duration("DOWNLOAD_TIMEOUT", 45*time.Minute),
		MaxAudioBytes:         int64(integer("MAX_AUDIO_MB", 200)) << 20,
		MaxVideoBytes:         int64(integer("MAX_VIDEO_MB", 2560)) << 20,
	}
	var missing []string
	if len(c.WebhookSecrets) == 0 {
		missing = append(missing, "WEBHOOK_SECRET(S)")
	}
	if c.DatabaseURL == "" {
		missing = append(missing, "DATABASE_URL")
	}
	if c.S3Bucket == "" {
		missing = append(missing, "S3_BUCKET")
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing required env: %s", strings.Join(missing, ", "))
	}
	if c.S3PartSize < 5<<20 {
		return c, fmt.Errorf("S3_PART_SIZE_MB must be >= 5")
	}
	if c.HeartbeatInterval >= c.LeaseDuration {
		return c, fmt.Errorf("HEARTBEAT_INTERVAL must be shorter than LEASE_DURATION")
	}
	return c, nil
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return def
}

func list(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func integer(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func boolean(k string, def bool) bool {
	if v, err := strconv.ParseBool(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func duration(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}
