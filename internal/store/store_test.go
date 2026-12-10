package store

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Needs Postgres:  docker compose up -d postgres
//
//	TEST_DATABASE_URL=postgres://recordings:recordings@localhost:5432/recordings_test go test ./internal/store
func open(t *testing.T) *Store {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	s, err := Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	s.DB.Exec(context.Background(), "TRUNCATE recordings")
	t.Cleanup(s.DB.Close)
	return s
}

func status(t *testing.T, s *Store, id string) string {
	var st string
	s.DB.QueryRow(context.Background(), "SELECT status FROM recordings WHERE pharmacy_order_id=$1", id).Scan(&st)
	return st
}

// 50 copies of the same webhook at the same moment → exactly one row.
func TestDuplicateDeliveriesAtTheSameTime(t *testing.T) {
	s := open(t)
	var created atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.Insert(context.Background(), "NC-ORD-1", "AUDIO", "https://x/a.mp3", time.Now().Add(time.Hour))
			if err != nil {
				t.Error(err)
			}
			if ok {
				created.Add(1)
			}
		}()
	}
	wg.Wait()
	if created.Load() != 1 {
		t.Fatalf("created %d rows, want 1", created.Load())
	}
}

// Many workers claiming at once never get the same recording.
func TestEachRecordingIsClaimedOnce(t *testing.T) {
	s, ctx := open(t), context.Background()
	for i := range 20 {
		s.Insert(ctx, "NC-ORD-"+string(rune('A'+i)), "AUDIO", "https://x/a.mp3", time.Now().Add(time.Hour))
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, _, err := s.Claim(ctx, time.Hour)
				if err != nil || j == nil {
					return
				}
				mu.Lock()
				seen[j.OrderID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != 20 {
		t.Fatalf("claimed %d recordings, want 20", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s claimed %d times", id, n)
		}
	}
}

// A duplicate arriving while we download doesn't start a second download.
func TestDuplicateDuringDownloadIsIgnored(t *testing.T) {
	s, ctx := open(t), context.Background()
	s.Insert(ctx, "NC-ORD-1", "AUDIO", "https://x/a.mp3", time.Now().Add(time.Hour))
	if j, _, _ := s.Claim(ctx, time.Hour); j == nil {
		t.Fatal("nothing claimed")
	}
	if ok, _ := s.Insert(ctx, "NC-ORD-1", "AUDIO", "https://x/a.mp3", time.Now().Add(time.Hour)); ok {
		t.Fatal("duplicate was inserted")
	}
	if j, _, _ := s.Claim(ctx, time.Hour); j != nil {
		t.Fatal("duplicate started a second download")
	}
}

// A worker that crashed mid-download leaves the row DOWNLOADING; once the
// claim is stale another worker takes it, and the old worker can't write.
func TestCrashedWorkersJobIsPickedUpAgain(t *testing.T) {
	s, ctx := open(t), context.Background()
	s.Insert(ctx, "NC-ORD-1", "VIDEO", "https://x/v.mp4", time.Now().Add(time.Hour))
	old, _, _ := s.Claim(ctx, time.Hour)
	if j, _, _ := s.Claim(ctx, time.Hour); j != nil {
		t.Fatal("claimed while the first worker is still within its time")
	}
	time.Sleep(50 * time.Millisecond)
	again, _, _ := s.Claim(ctx, 10*time.Millisecond) // stale after 10 ms
	if again == nil || again.Attempt != 2 {
		t.Fatalf("stale claim not picked up: %+v", again)
	}
	s.Stored(ctx, old, 1, "stale-worker") // ignored: no longer its row
	s.Stored(ctx, again, 2, "recordings/NC-ORD-1/video.mp4")
	var key string
	s.DB.QueryRow(ctx, "SELECT s3_key FROM recordings").Scan(&key)
	if key != "recordings/NC-ORD-1/video.mp4" {
		t.Fatalf("key = %q", key)
	}
}

// A recording whose link has expired is marked EXPIRED, never downloaded.
func TestExpiredLinkIsNotClaimed(t *testing.T) {
	s, ctx := open(t), context.Background()
	s.Insert(ctx, "NC-ORD-1", "AUDIO", "https://x/a.mp3", time.Now().Add(-time.Minute))
	j, expired, _ := s.Claim(ctx, time.Hour)
	if j != nil || len(expired) != 1 {
		t.Fatalf("claimed %v, expired %v", j, expired)
	}
	if st := status(t, s, "NC-ORD-1"); st != "EXPIRED" {
		t.Fatalf("status = %s, want EXPIRED", st)
	}
}
