// Package store persists recordings in Postgres. The recordings table is
// both the system of record and the work queue (claimed with
// FOR UPDATE SKIP LOCKED), so accepting a webhook and enqueueing its job is a
// single atomic write: we never answer 200 for an event we did not save.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/codesbykunal/s3upload/internal/recording"
)

//go:embed schema.sql
var schema string

// ErrNotFound is returned by Get when no row matches.
var ErrNotFound = errors.New("recording not found")

type Postgres struct {
	Pool *pgxpool.Pool
}

func Open(ctx context.Context, url string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Postgres{Pool: pool}, nil
}

func (s *Postgres) Close() { s.Pool.Close() }

func (s *Postgres) Ping(ctx context.Context) error { return s.Pool.Ping(ctx) }

// Migrate creates the schema. It is idempotent and safe to run on every start;
// a real deployment would use a migration tool, but one table doesn't need it.
func (s *Postgres) Migrate(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, schema)
	return err
}

const columns = `id, pharmacy_order_id, myrx_reference_id, recording_type, status,
	source_path, COALESCE(source_url, ''), url_expires_at, event_updated_at,
	attempts, next_attempt_at, lease_expires_at, last_error,
	s3_bucket, s3_key, size_bytes, content_type, sha256,
	created_at, updated_at, stored_at`

func scan(row pgx.Row) (recording.Recording, error) {
	var r recording.Recording
	var typ, status string
	err := row.Scan(&r.ID, &r.PharmacyOrderID, &r.MyrxReferenceID, &typ, &status,
		&r.SourcePath, &r.SourceURL, &r.URLExpiresAt, &r.EventUpdatedAt,
		&r.Attempts, &r.NextAttemptAt, &r.LeaseExpiresAt, &r.LastError,
		&r.S3Bucket, &r.S3Key, &r.SizeBytes, &r.ContentType, &r.SHA256,
		&r.CreatedAt, &r.UpdatedAt, &r.StoredAt)
	r.Type, r.Status = recording.Type(typ), recording.Status(status)
	return r, err
}

// Receive records a webhook delivery idempotently.
//
// The first delivery inserts a RECEIVED row (or EXPIRED if the link is already
// dead). Later deliveries for the same pharmacyOrderId never create a second
// row. Concurrent first deliveries are serialised by the unique constraint:
// one INSERT wins and the other falls through to the duplicate path.
func (s *Postgres) Receive(ctx context.Context, ev recording.Event) (recording.ReceiveResult, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	status := recording.StatusReceived
	lastErr := ""
	var sourceURL any = ev.SourceURL
	if ev.ExpiredOnArrival {
		status, lastErr, sourceURL = recording.StatusExpired, "recording link already expired when the webhook arrived", nil
	}

	var id int64
	err = tx.QueryRow(ctx, `
		INSERT INTO recordings (pharmacy_order_id, myrx_reference_id, recording_type, status,
			source_path, source_url, url_expires_at, event_updated_at, last_error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (pharmacy_order_id) DO NOTHING
		RETURNING id`,
		ev.PharmacyOrderID, ev.MyrxReferenceID, string(ev.Type), string(status),
		ev.SourcePath, sourceURL, ev.URLExpiresAt, ev.EventUpdatedAt, lastErr,
	).Scan(&id)
	switch {
	case err == nil:
		return recording.ReceiveCreated, tx.Commit(ctx)
	case !errors.Is(err, pgx.ErrNoRows):
		return "", fmt.Errorf("insert recording: %w", err)
	}

	// Already known. Lock it so the decision below is consistent with any
	// worker that is about to touch the row.
	cur, err := scan(tx.QueryRow(ctx,
		`SELECT `+columns+` FROM recordings WHERE pharmacy_order_id = $1 FOR UPDATE`, ev.PharmacyOrderID))
	if err != nil {
		return "", fmt.Errorf("load existing recording: %w", err)
	}

	if cur.Type != ev.Type {
		return recording.ReceiveConflict, tx.Commit(ctx)
	}

	newerLink := ev.URLExpiresAt.After(cur.URLExpiresAt) && !ev.ExpiredOnArrival
	switch {
	case newerLink && (cur.Status == recording.StatusFailed || cur.Status == recording.StatusExpired):
		// A fresh link for a recording we gave up on: start over.
		_, err = tx.Exec(ctx, `
			UPDATE recordings
			   SET status = 'RECEIVED', source_url = $2, source_path = $3, url_expires_at = $4,
			       event_updated_at = $5, attempts = 0, next_attempt_at = now(),
			       lease_expires_at = NULL, updated_at = now()
			 WHERE id = $1`,
			cur.ID, ev.SourceURL, ev.SourcePath, ev.URLExpiresAt, ev.EventUpdatedAt)
		if err != nil {
			return "", err
		}
		return recording.ReceiveRefreshed, tx.Commit(ctx)
	case newerLink && cur.Status == recording.StatusReceived:
		// Waiting for a retry: keep the longer-lived link.
		_, err = tx.Exec(ctx, `
			UPDATE recordings SET source_url = $2, source_path = $3, url_expires_at = $4, updated_at = now()
			 WHERE id = $1`, cur.ID, ev.SourceURL, ev.SourcePath, ev.URLExpiresAt)
		if err != nil {
			return "", err
		}
	}
	return recording.ReceiveDuplicate, tx.Commit(ctx)
}

// Claim atomically moves up to n due RECEIVED rows to DOWNLOADING and returns
// them. SKIP LOCKED lets many workers (in many processes) claim in parallel
// without ever handing the same row to two of them. Rows whose link expires
// within `safety` are left for the sweeper to mark EXPIRED.
func (s *Postgres) Claim(ctx context.Context, n int, lease, safety time.Duration) ([]recording.Recording, error) {
	rows, err := s.Pool.Query(ctx, `
		UPDATE recordings r
		   SET status = 'DOWNLOADING', attempts = r.attempts + 1,
		       lease_expires_at = now() + $2::interval, updated_at = now()
		 WHERE r.id IN (
		       SELECT id FROM recordings
		        WHERE status = 'RECEIVED' AND next_attempt_at <= now()
		          AND url_expires_at > now() + $3::interval
		        ORDER BY url_expires_at        -- most urgent link first
		        LIMIT $1
		        FOR UPDATE SKIP LOCKED)
		RETURNING `+columnsFor("r"), n, lease, safety)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recording.Recording
	for rows.Next() {
		r, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func columnsFor(alias string) string {
	return fmt.Sprintf(`%[1]s.id, %[1]s.pharmacy_order_id, %[1]s.myrx_reference_id, %[1]s.recording_type, %[1]s.status,
	%[1]s.source_path, COALESCE(%[1]s.source_url, ''), %[1]s.url_expires_at, %[1]s.event_updated_at,
	%[1]s.attempts, %[1]s.next_attempt_at, %[1]s.lease_expires_at, %[1]s.last_error,
	%[1]s.s3_bucket, %[1]s.s3_key, %[1]s.size_bytes, %[1]s.content_type, %[1]s.sha256,
	%[1]s.created_at, %[1]s.updated_at, %[1]s.stored_at`, alias)
}

// fenced runs an UPDATE that only applies while the caller still owns the
// claim. It returns false if the lease was lost (reclaimed by the sweeper and
// possibly picked up by another worker).
func (s *Postgres) fenced(ctx context.Context, sql string, id int64, attempt int, args ...any) (bool, error) {
	tag, err := s.Pool.Exec(ctx, sql+` WHERE id = $1 AND status = 'DOWNLOADING' AND attempts = $2`,
		append([]any{id, attempt}, args...)...)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Heartbeat extends the lease of a running transfer.
func (s *Postgres) Heartbeat(ctx context.Context, id int64, attempt int, lease time.Duration) (bool, error) {
	return s.fenced(ctx, `UPDATE recordings SET lease_expires_at = now() + $3::interval`, id, attempt, lease)
}

func (s *Postgres) MarkStored(ctx context.Context, id int64, attempt int, o recording.StoredObject) (bool, error) {
	return s.fenced(ctx, `
		UPDATE recordings
		   SET status = 'STORED', s3_bucket = $3, s3_key = $4, size_bytes = $5, content_type = $6,
		       sha256 = $7, source_url = NULL, lease_expires_at = NULL, last_error = '',
		       stored_at = now(), updated_at = now()`,
		id, attempt, o.Bucket, o.Key, o.SizeBytes, o.ContentType, o.SHA256)
}

// MarkRetry puts the row back in the queue for another attempt at nextAt.
func (s *Postgres) MarkRetry(ctx context.Context, id int64, attempt int, nextAt time.Time, msg string) (bool, error) {
	return s.fenced(ctx, `
		UPDATE recordings
		   SET status = 'RECEIVED', next_attempt_at = $3, lease_expires_at = NULL,
		       last_error = $4, updated_at = now()`,
		id, attempt, nextAt, truncate(msg))
}

// MarkTerminal moves the row to FAILED or EXPIRED and drops the source URL.
func (s *Postgres) MarkTerminal(ctx context.Context, id int64, attempt int, status recording.Status, msg string) (bool, error) {
	if status != recording.StatusFailed && status != recording.StatusExpired {
		return false, fmt.Errorf("not a terminal failure status: %s", status)
	}
	return s.fenced(ctx, `
		UPDATE recordings
		   SET status = $3, source_url = NULL, lease_expires_at = NULL,
		       last_error = $4, updated_at = now()`,
		id, attempt, string(status), truncate(msg))
}

// ReclaimStale returns rows whose worker stopped heartbeating (crash, OOM,
// deploy) to the queue. The bumped attempts value fences off the old worker.
func (s *Postgres) ReclaimStale(ctx context.Context) (int64, error) {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE recordings
		   SET status = 'RECEIVED', next_attempt_at = now(), lease_expires_at = NULL,
		       last_error = 'lease expired: worker stopped while downloading', updated_at = now()
		 WHERE status = 'DOWNLOADING' AND lease_expires_at < now()`)
	return tag.RowsAffected(), err
}

// ExpireOverdue marks queued rows whose link can no longer be used as EXPIRED.
func (s *Postgres) ExpireOverdue(ctx context.Context, safety time.Duration) (int64, error) {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE recordings
		   SET status = 'EXPIRED', source_url = NULL,
		       last_error = CASE WHEN last_error = '' THEN 'link expired before it could be downloaded'
		                         ELSE 'link expired before a successful retry; last error: ' || last_error END,
		       updated_at = now()
		 WHERE status = 'RECEIVED' AND url_expires_at <= now() + $1::interval`, safety)
	return tag.RowsAffected(), err
}

func (s *Postgres) Get(ctx context.Context, pharmacyOrderID string) (recording.Recording, error) {
	r, err := scan(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM recordings WHERE pharmacy_order_id = $1`, pharmacyOrderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

// Stats feeds the queue-health gauges.
type Stats struct {
	ByStatus             map[recording.Status]int64
	OldestPending        time.Duration
	MinTimeToExpiry      time.Duration
	HasPendingWithExpiry bool
}

func (s *Postgres) Stats(ctx context.Context) (Stats, error) {
	st := Stats{ByStatus: map[recording.Status]int64{}}
	rows, err := s.Pool.Query(ctx, `SELECT status, count(*) FROM recordings GROUP BY status`)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var k string
		var v int64
		if err := rows.Scan(&k, &v); err != nil {
			rows.Close()
			return st, err
		}
		st.ByStatus[recording.Status(k)] = v
	}
	rows.Close()
	var oldest, ttl *float64
	err = s.Pool.QueryRow(ctx, `
		SELECT EXTRACT(EPOCH FROM now() - min(next_attempt_at) FILTER (WHERE status = 'RECEIVED' AND next_attempt_at <= now())),
		       EXTRACT(EPOCH FROM min(url_expires_at) - now())
		  FROM recordings WHERE status IN ('RECEIVED', 'DOWNLOADING')`).Scan(&oldest, &ttl)
	if err != nil {
		return st, err
	}
	if oldest != nil {
		st.OldestPending = time.Duration(*oldest * float64(time.Second))
	}
	if ttl != nil {
		st.MinTimeToExpiry = time.Duration(*ttl * float64(time.Second))
		st.HasPendingWithExpiry = true
	}
	return st, nil
}

func truncate(s string) string {
	if len(s) > 1000 {
		return s[:1000]
	}
	return s
}
