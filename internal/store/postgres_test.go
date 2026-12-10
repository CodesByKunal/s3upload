package store

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codesbykunal/s3upload/internal/recording"
)

// These tests need a real Postgres, because the guarantees under test
// (unique constraint, row locks, SKIP LOCKED) live in the database.
//
//	docker compose up -d postgres
//	TEST_DATABASE_URL=postgres://recordings:recordings@localhost:5432/recordings_test?sslmode=disable go test ./internal/store/
func testDB(t *testing.T) *Postgres {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	db, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `TRUNCATE recordings`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

var seq atomic.Int64

func event(typ recording.Type) recording.Event {
	return recording.Event{
		PharmacyOrderID: fmt.Sprintf("NC-ORD-TEST-%d", seq.Add(1)),
		MyrxReferenceID: "ref",
		Type:            typ,
		SourcePath:      "27-Nov-2026/x.mp3",
		SourceURL:       "https://bucket/x.mp3?sig=1",
		URLExpiresAt:    time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond),
		EventUpdatedAt:  time.Now().UTC(),
	}
}

const (
	lease  = time.Minute
	safety = 30 * time.Second
)

func TestReceiveIsIdempotent(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeAudio)
	for i, want := range []recording.ReceiveResult{recording.ReceiveCreated, recording.ReceiveDuplicate, recording.ReceiveDuplicate} {
		got, err := db.Receive(ctx, ev)
		if err != nil || got != want {
			t.Fatalf("delivery %d: got %q, %v; want %q", i+1, got, err, want)
		}
	}
	var n int
	_ = db.Pool.QueryRow(ctx, `SELECT count(*) FROM recordings WHERE pharmacy_order_id = $1`, ev.PharmacyOrderID).Scan(&n)
	if n != 1 {
		t.Fatalf("%d rows, want 1", n)
	}
}

func TestConcurrentDuplicateDeliveries(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeVideo)
	const n = 50
	var created, dup atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := db.Receive(ctx, ev)
			if err != nil {
				t.Error(err)
				return
			}
			switch res {
			case recording.ReceiveCreated:
				created.Add(1)
			case recording.ReceiveDuplicate:
				dup.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if created.Load() != 1 || dup.Load() != n-1 {
		t.Fatalf("created=%d duplicate=%d, want 1/%d", created.Load(), dup.Load(), n-1)
	}
}

func TestConcurrentClaimsHandOutEachRowOnce(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	const rows, workers = 20, 10
	for i := 0; i < rows; i++ {
		if _, err := db.Receive(ctx, event(recording.TypeAudio)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				recs, err := db.Claim(ctx, 3, lease, safety)
				if err != nil {
					t.Error(err)
					return
				}
				if len(recs) == 0 {
					return
				}
				mu.Lock()
				for _, r := range recs {
					seen[r.ID]++
					if r.Status != recording.StatusDownloading || r.Attempts != 1 {
						t.Errorf("claimed row in state %s attempts %d", r.Status, r.Attempts)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != rows {
		t.Fatalf("claimed %d distinct rows, want %d", len(seen), rows)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("row %d claimed %d times", id, c)
		}
	}
}

func TestDuplicateWhileDownloadingDoesNotRequeue(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeVideo)
	_, _ = db.Receive(ctx, ev)
	recs, _ := db.Claim(ctx, 10, lease, safety)
	if len(recs) != 1 {
		t.Fatalf("claimed %d", len(recs))
	}
	// The partner retries (our 200 got lost) while the download runs.
	if res, _ := db.Receive(ctx, ev); res != recording.ReceiveDuplicate {
		t.Fatalf("got %s", res)
	}
	if again, _ := db.Claim(ctx, 10, lease, safety); len(again) != 0 {
		t.Fatal("a duplicate delivery must not let a second worker start the same download")
	}
	r, _ := db.Get(ctx, ev.PharmacyOrderID)
	if r.Status != recording.StatusDownloading {
		t.Fatalf("status %s", r.Status)
	}
}

func TestStoredRecordingIgnoresDuplicatesAndDropsURL(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeAudio)
	_, _ = db.Receive(ctx, ev)
	recs, _ := db.Claim(ctx, 1, lease, safety)
	ok, err := db.MarkStored(ctx, recs[0].ID, recs[0].Attempts, recording.StoredObject{
		Bucket: "b", Key: "consultations/x/audio/x.mp3", SizeBytes: 123, ContentType: "audio/mpeg", SHA256: "abc"})
	if !ok || err != nil {
		t.Fatalf("MarkStored = %v, %v", ok, err)
	}
	newer := ev
	newer.URLExpiresAt = ev.URLExpiresAt.Add(time.Hour)
	if res, _ := db.Receive(ctx, newer); res != recording.ReceiveDuplicate {
		t.Fatalf("got %s", res)
	}
	r, _ := db.Get(ctx, ev.PharmacyOrderID)
	if r.Status != recording.StatusStored || r.SourceURL != "" || *r.SizeBytes != 123 || r.S3Key == "" || r.StoredAt == nil {
		t.Fatalf("unexpected row %+v", r)
	}
}

func TestFencingAfterLeaseReclaimed(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeVideo)
	_, _ = db.Receive(ctx, ev)
	old, _ := db.Claim(ctx, 1, time.Millisecond, safety) // lease expires immediately
	time.Sleep(20 * time.Millisecond)
	if n, err := db.ReclaimStale(ctx); n != 1 || err != nil {
		t.Fatalf("ReclaimStale = %d, %v", n, err)
	}
	fresh, _ := db.Claim(ctx, 1, lease, safety)
	if len(fresh) != 1 || fresh[0].Attempts != 2 {
		t.Fatalf("re-claim: %+v", fresh)
	}
	// The original (stalled) worker wakes up and tries to report.
	if ok, _ := db.MarkStored(ctx, old[0].ID, old[0].Attempts, recording.StoredObject{Key: "stale"}); ok {
		t.Fatal("stale worker overwrote the row")
	}
	if ok, _ := db.Heartbeat(ctx, old[0].ID, old[0].Attempts, lease); ok {
		t.Fatal("stale worker extended someone else's lease")
	}
	if ok, _ := db.MarkStored(ctx, fresh[0].ID, fresh[0].Attempts, recording.StoredObject{Key: "fresh"}); !ok {
		t.Fatal("current owner could not mark stored")
	}
}

func TestRetryScheduling(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	_, _ = db.Receive(ctx, event(recording.TypeAudio))
	recs, _ := db.Claim(ctx, 1, lease, safety)
	if ok, _ := db.MarkRetry(ctx, recs[0].ID, recs[0].Attempts, time.Now().Add(time.Hour), "503"); !ok {
		t.Fatal("MarkRetry failed")
	}
	if again, _ := db.Claim(ctx, 1, lease, safety); len(again) != 0 {
		t.Fatal("row claimed before next_attempt_at")
	}
	_, _ = db.Pool.Exec(ctx, `UPDATE recordings SET next_attempt_at = now()`)
	again, _ := db.Claim(ctx, 1, lease, safety)
	if len(again) != 1 || again[0].Attempts != 2 || again[0].LastError != "503" {
		t.Fatalf("got %+v", again)
	}
}

func TestExpiry(t *testing.T) {
	db, ctx := testDB(t), context.Background()

	// Expired on arrival: recorded, never claimed.
	dead := event(recording.TypeAudio)
	dead.ExpiredOnArrival = true
	if res, _ := db.Receive(ctx, dead); res != recording.ReceiveCreated {
		t.Fatalf("got %s", res)
	}
	r, _ := db.Get(ctx, dead.PharmacyOrderID)
	if r.Status != recording.StatusExpired || r.SourceURL != "" {
		t.Fatalf("row %+v", r)
	}

	// Queued but the link runs out before a worker gets to it.
	late := event(recording.TypeAudio)
	late.URLExpiresAt = time.Now().Add(10 * time.Second) // inside the 30s safety margin
	_, _ = db.Receive(ctx, late)
	if recs, _ := db.Claim(ctx, 10, lease, safety); len(recs) != 0 {
		t.Fatal("claimed a row whose link is about to expire")
	}
	if n, _ := db.ExpireOverdue(ctx, safety); n != 1 {
		t.Fatalf("ExpireOverdue = %d", n)
	}
	r, _ = db.Get(ctx, late.PharmacyOrderID)
	if r.Status != recording.StatusExpired {
		t.Fatalf("status %s", r.Status)
	}
}

func TestNewerLinkRevivesFailedOrExpiredRecording(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeAudio)
	_, _ = db.Receive(ctx, ev)
	recs, _ := db.Claim(ctx, 1, lease, safety)
	_, _ = db.MarkTerminal(ctx, recs[0].ID, recs[0].Attempts, recording.StatusExpired, "expired")

	// Same link again (plain retry): stays expired.
	if res, _ := db.Receive(ctx, ev); res != recording.ReceiveDuplicate {
		t.Fatalf("got %s", res)
	}
	// Partner re-issues with a fresh link: queued again from scratch.
	fresh := ev
	fresh.SourceURL = "https://bucket/x.mp3?sig=2"
	fresh.URLExpiresAt = ev.URLExpiresAt.Add(time.Hour)
	if res, _ := db.Receive(ctx, fresh); res != recording.ReceiveRefreshed {
		t.Fatalf("got %s", res)
	}
	again, _ := db.Claim(ctx, 1, lease, safety)
	if len(again) != 1 || again[0].SourceURL != fresh.SourceURL || again[0].Attempts != 1 {
		t.Fatalf("got %+v", again)
	}
}

func TestConflictingTypeIsNotApplied(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	ev := event(recording.TypeAudio)
	_, _ = db.Receive(ctx, ev)
	other := ev
	other.Type = recording.TypeVideo
	if res, _ := db.Receive(ctx, other); res != recording.ReceiveConflict {
		t.Fatalf("got %s", res)
	}
	r, _ := db.Get(ctx, ev.PharmacyOrderID)
	if r.Type != recording.TypeAudio {
		t.Fatal("conflicting delivery changed the row")
	}
}

func TestStats(t *testing.T) {
	db, ctx := testDB(t), context.Background()
	_, _ = db.Receive(ctx, event(recording.TypeAudio))
	_, _ = db.Receive(ctx, event(recording.TypeAudio))
	_, _ = db.Claim(ctx, 1, lease, safety)
	st, err := db.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.ByStatus[recording.StatusReceived] != 1 || st.ByStatus[recording.StatusDownloading] != 1 || !st.HasPendingWithExpiry {
		t.Fatalf("%+v", st)
	}
}
