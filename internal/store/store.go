// Package store keeps the recordings table in Postgres.
//
// The table doubles as the job queue: the webhook INSERTs a RECEIVED row,
// and workers "claim" rows with UPDATE … FOR UPDATE SKIP LOCKED, which
// guarantees two workers never get the same row.
package store

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Don't start a download with less than this much time left on the link.
const ExpiryMargin = 30 * time.Second

type Store struct{ DB *pgxpool.Pool }

func Open(ctx context.Context, url string) (*Store, error) {
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{DB: db}, nil
}

// Insert saves a new recording as RECEIVED. Returns false (and changes
// nothing) if this order is already known, i.e. a duplicate delivery.
func (s *Store) Insert(ctx context.Context, orderID, recType, url string, expiresAt time.Time) (bool, error) {
	tag, err := s.DB.Exec(ctx, `
		INSERT INTO recordings (pharmacy_order_id, recording_type, status, recording_url, url_expires_at)
		VALUES ($1, $2, 'RECEIVED', $3, $4)
		ON CONFLICT (pharmacy_order_id) DO NOTHING`, orderID, recType, url, expiresAt)
	return tag.RowsAffected() == 1, err
}

// Job is a claimed recording.
type Job struct {
	OrderID   string
	Type      string
	URL       string
	ExpiresAt time.Time
	Attempt   int
}

// Claim gives the caller the next recording to download (nil if there is
// none), plus the ids of any recordings it just marked EXPIRED.
//
// A row is up for grabs if it is
//   - RECEIVED and due (new, or waiting for a retry), or
//   - DOWNLOADING but claimed longer ago than `stale` — its worker crashed.
//     (A live worker can't run that long: its download is cancelled at the
//     download timeout, and stale is set above that.)
//
// Rows whose link is about to expire are marked EXPIRED instead: retrying
// them would only get a 403.
func (s *Store) Claim(ctx context.Context, stale time.Duration) (*Job, []string, error) {
	const claimable = `(status = 'RECEIVED' AND next_attempt_at <= now())
	                OR (status = 'DOWNLOADING' AND claimed_at < now() - $1::interval)`

	rows, err := s.DB.Query(ctx, `
		UPDATE recordings
		   SET status = 'EXPIRED', recording_url = NULL, updated_at = now(),
		       last_error = COALESCE(last_error || ' / ', '') || 'link expired before it could be downloaded'
		 WHERE (`+claimable+`) AND url_expires_at <= now() + $2::interval
		RETURNING pharmacy_order_id`, stale, ExpiryMargin)
	if err != nil {
		return nil, nil, err
	}
	expired, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, nil, err
	}

	var j Job
	err = s.DB.QueryRow(ctx, `
		UPDATE recordings
		   SET status = 'DOWNLOADING', attempts = attempts + 1, claimed_at = now(), updated_at = now()
		 WHERE pharmacy_order_id = (
		       SELECT pharmacy_order_id FROM recordings
		        WHERE `+claimable+`
		        ORDER BY url_expires_at          -- most urgent link first
		        LIMIT 1
		        FOR UPDATE SKIP LOCKED)
		RETURNING pharmacy_order_id, recording_type, recording_url, url_expires_at, attempts`, stale,
	).Scan(&j.OrderID, &j.Type, &j.URL, &j.ExpiresAt, &j.Attempt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, expired, nil
		}
		return nil, expired, err
	}
	return &j, expired, nil
}

// The three outcomes below only apply if this worker still owns the row
// (status DOWNLOADING with the same attempt number). If a stale claim was
// taken over by another worker, the old worker's late write is ignored.
const owned = ` WHERE pharmacy_order_id = $1 AND status = 'DOWNLOADING' AND attempts = $2`

// Stored marks the recording as safely in our bucket.
func (s *Store) Stored(ctx context.Context, j *Job, size int64, key string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE recordings SET status = 'STORED', size_bytes = $3, s3_key = $4,
		       recording_url = NULL, last_error = NULL, updated_at = now()`+owned,
		j.OrderID, j.Attempt, size, key)
	return err
}

// Retry puts the recording back in the queue for another attempt at `at`.
func (s *Store) Retry(ctx context.Context, j *Job, at time.Time, reason string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE recordings SET status = 'RECEIVED', next_attempt_at = $3, last_error = $4, updated_at = now()`+owned,
		j.OrderID, j.Attempt, at, reason)
	return err
}

// GiveUp marks the recording FAILED or EXPIRED. Someone needs to ask the
// partner for a new link (they keep files for 7 days).
func (s *Store) GiveUp(ctx context.Context, j *Job, status, reason string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE recordings SET status = $3, last_error = $4, recording_url = NULL, updated_at = now()`+owned,
		j.OrderID, j.Attempt, status, reason)
	return err
}
