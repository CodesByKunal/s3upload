// Command simulator plays the consultation partner:
//
//   - it serves fake MP3/MP4 recordings behind "pre-signed" links that expire,
//     can fail N times, can be cut off mid-body, or can 404;
//   - it sends signed webhooks for a scenario, retrying non-2xx answers at
//     5, 10 and 15 seconds like the real partner;
//   - it then polls the service's admin API and prints where each recording
//     ended up.
//
// Files are generated on the fly, so a 2 GB "video" costs no disk or memory.
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	listen    = flag.String("listen", ":9100", "address the fake partner bucket listens on")
	fileBase  = flag.String("file-base", "http://localhost:9100", "base URL the service will use to reach this simulator")
	target    = flag.String("webhook", "http://localhost:8080/webhooks/consultation-recordings", "webhook endpoint")
	admin     = flag.String("admin", "http://localhost:9090", "service admin API, for printing results ('' to skip)")
	secret    = flag.String("secret", envOr("WEBHOOK_SECRET", "local-dev-secret"), "shared HMAC secret")
	scenario  = flag.String("scenario", "all", "audio|video|duplicate|concurrent-duplicate|burst|flaky|partial|expired|expires-mid-retry|not-found|bad-signature|all")
	videoMB   = flag.Int("video-mb", 64, "size of generated videos in MB (try 2048)")
	burstN    = flag.Int("burst", 10, "recordings in the burst scenario")
	keepAlive = flag.Bool("serve", false, "keep serving files after the scenario finishes")
	waitFor   = flag.Duration("wait", 3*time.Minute, "how long to wait for recordings to settle")
)

// linkKey signs our fake pre-signed URLs so tampering with them is detected,
// like S3 does.
var linkKey = func() []byte { b := make([]byte, 32); _, _ = rand.Read(b); return b }()

func main() {
	flag.Parse()
	srv := &http.Server{Addr: *listen, Handler: http.HandlerFunc(serveFile), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	time.Sleep(200 * time.Millisecond)

	run := map[string]func() []string{
		"audio":                func() []string { return one(job{typ: "AUDIO", sizeMB: 3}) },
		"video":                func() []string { return one(job{typ: "VIDEO", sizeMB: *videoMB}) },
		"duplicate":            duplicate,
		"concurrent-duplicate": concurrentDuplicate,
		"burst":                burst,
		"flaky":                func() []string { return one(job{typ: "AUDIO", sizeMB: 3, fail: 2}) },
		"partial":              func() []string { return one(job{typ: "VIDEO", sizeMB: 20, truncate: 1}) },
		"expired":              func() []string { return one(job{typ: "AUDIO", sizeMB: 3, ttl: -time.Minute}) },
		"expires-mid-retry":    func() []string { return one(job{typ: "AUDIO", sizeMB: 3, ttl: 50 * time.Second, fail: 1000}) },
		"not-found":            func() []string { return one(job{typ: "AUDIO", sizeMB: 3, notFound: true}) },
		"bad-signature":        badSignature,
	}
	order := []string{"audio", "video", "duplicate", "concurrent-duplicate", "flaky", "partial",
		"expired", "not-found", "bad-signature", "burst", "expires-mid-retry"}

	var ids []string
	if *scenario == "all" {
		for _, name := range order {
			log.Printf("=== scenario %s", name)
			ids = append(ids, run[name]()...)
		}
	} else if f, ok := run[*scenario]; ok {
		ids = f()
	} else {
		log.Fatalf("unknown scenario %q", *scenario)
	}

	if *admin != "" && len(ids) > 0 {
		report(ids)
	}
	if *keepAlive {
		log.Printf("serving files on %s; Ctrl-C to stop", *listen)
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
	}
}

type job struct {
	typ      string
	sizeMB   int
	ttl      time.Duration // link lifetime; default 1h
	fail     int           // first N downloads answer 500
	truncate int           // first N downloads are cut off half way
	notFound bool
	orderID  string
}

var seq atomic.Int64

func (j *job) payload() map[string]any {
	if j.orderID == "" {
		j.orderID = fmt.Sprintf("NC-ORD-%s-%04d", time.Now().Format("20060102-150405"), seq.Add(1))
	}
	if j.ttl == 0 {
		j.ttl = time.Hour
	}
	ext, status := ".mp3", "AUDIO_RECORDING_AVAILABLE"
	if j.typ == "VIDEO" {
		ext, status = ".mp4", "VIDEO_RECORDING_AVAILABLE"
	}
	now := time.Now()
	exp := now.Add(j.ttl)
	p := fmt.Sprintf("%s/%s%s", now.Format("02-Jan-2006"), uuid(), ext)
	q := url.Values{}
	q.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	q.Set("X-Amz-Date", now.UTC().Format("20060102T150405Z"))
	q.Set("X-Amz-Expires", strconv.Itoa(int(j.ttl.Seconds())))
	q.Set("exp", strconv.FormatInt(exp.UnixMilli(), 10))
	q.Set("size", strconv.Itoa(j.sizeMB<<20))
	q.Set("fail", strconv.Itoa(j.fail))
	q.Set("truncate", strconv.Itoa(j.truncate))
	if j.notFound {
		q.Set("missing", "1")
	}
	q.Set("X-Amz-Signature", sign(p, q))
	return map[string]any{
		"pharmacyOrderId":             j.orderID,
		"myrxReferenceId":             uuid(),
		"status":                      status,
		"reason":                      nil,
		"orderCancelCode":             nil,
		"updateTimeMillis":            now.UnixMilli(),
		"doctor":                      nil,
		"callerId":                    nil,
		"maxHoldThresholdReached":     nil,
		"recordingType":               j.typ,
		"recordingPath":               p,
		"recordingUrl":                *fileBase + "/" + p + "?" + q.Encode(),
		"recordingUrlExpiresAtMillis": exp.UnixMilli(),
	}
}

func one(j job) []string {
	p := j.payload()
	deliver(p, signature(j.orderID), true)
	return []string{j.orderID}
}

func duplicate() []string {
	j := job{typ: "AUDIO", sizeMB: 3}
	p := j.payload()
	for i := 0; i < 3; i++ {
		deliver(p, signature(j.orderID), false)
		time.Sleep(300 * time.Millisecond)
	}
	return []string{j.orderID}
}

func concurrentDuplicate() []string {
	j := job{typ: "VIDEO", sizeMB: 32}
	p := j.payload()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); deliver(p, signature(j.orderID), false) }()
	}
	wg.Wait()
	return []string{j.orderID}
}

func burst() []string {
	var ids []string
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < *burstN; i++ {
		j := job{typ: "AUDIO", sizeMB: 4}
		if i%2 == 0 {
			j = job{typ: "VIDEO", sizeMB: *videoMB}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := j.payload()
			deliver(p, signature(j.orderID), true)
			mu.Lock()
			ids = append(ids, j.orderID)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return ids
}

func badSignature() []string {
	j := job{typ: "AUDIO", sizeMB: 3}
	p := j.payload()
	code := post(p, strings.Repeat("ab", 32))
	log.Printf("bad signature -> HTTP %d (want 401)", code)
	code = post(p, "")
	log.Printf("missing signature -> HTTP %d (want 401)", code)
	return nil
}

func signature(orderID string) string {
	m := hmac.New(sha256.New, []byte(*secret))
	m.Write([]byte(orderID))
	return hex.EncodeToString(m.Sum(nil))
}

// deliver sends the webhook, retrying like the partner: up to 3 more times
// at 5, 10 and 15 seconds after a non-2xx answer.
func deliver(p map[string]any, sig string, retry bool) {
	delays := []time.Duration{5 * time.Second, 10 * time.Second, 15 * time.Second}
	for attempt := 0; ; attempt++ {
		code := post(p, sig)
		log.Printf("webhook %s attempt %d -> HTTP %d", p["pharmacyOrderId"], attempt+1, code)
		if code >= 200 && code < 300 || !retry || attempt == len(delays) {
			return
		}
		time.Sleep(delays[attempt])
	}
}

func post(p map[string]any, sig string) int {
	body, _ := json.Marshal(p)
	req, _ := http.NewRequest(http.MethodPost, *target, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set("x-order-signature", sig)
	}
	c := &http.Client{Timeout: 5 * time.Second} // the partner doesn't wait long
	resp, err := c.Do(req)
	if err != nil {
		log.Printf("webhook error: %v", err)
		return 0
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func report(ids []string) {
	deadline := time.Now().Add(*waitFor)
	pending := map[string]bool{}
	for _, id := range ids {
		pending[id] = true
	}
	results := map[string]map[string]any{}
	for len(pending) > 0 && time.Now().Before(deadline) {
		for id := range pending {
			resp, err := http.Get(*admin + "/recordings/" + id)
			if err != nil {
				continue
			}
			var r map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&r)
			resp.Body.Close()
			switch r["Status"] {
			case "STORED", "FAILED", "EXPIRED":
				results[id] = r
				delete(pending, id)
			}
		}
		time.Sleep(time.Second)
	}
	fmt.Println()
	fmt.Printf("%-32s %-8s %-6s %-9s %12s  %s\n", "pharmacyOrderId", "status", "type", "attempts", "bytes", "s3 key / last error")
	for _, id := range ids {
		r, ok := results[id]
		if !ok {
			fmt.Printf("%-32s %-8s\n", id, "PENDING")
			continue
		}
		detail := fmt.Sprint(r["S3Key"])
		if r["Status"] != "STORED" {
			detail = fmt.Sprint(r["LastError"])
		}
		size := "-"
		if r["SizeBytes"] != nil {
			size = fmt.Sprintf("%.0f", r["SizeBytes"])
		}
		fmt.Printf("%-32s %-8s %-6s %-9v %12s  %s\n", id, r["Status"], r["Type"], r["Attempts"], size, detail)
	}
}

// ---- fake partner bucket ----

var hits sync.Map // path -> *atomic.Int64

func serveFile(w http.ResponseWriter, r *http.Request) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	q := r.URL.Query()
	if !hmac.Equal([]byte(q.Get("X-Amz-Signature")), []byte(sign(p, q))) {
		s3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.")
		return
	}
	exp, _ := strconv.ParseInt(q.Get("exp"), 10, 64)
	if time.Now().UnixMilli() > exp {
		s3Error(w, http.StatusForbidden, "AccessDenied", "Request has expired")
		return
	}
	if q.Get("missing") == "1" {
		s3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	v, _ := hits.LoadOrStore(p, new(atomic.Int64))
	n := v.(*atomic.Int64).Add(1)
	fail, _ := strconv.Atoi(q.Get("fail"))
	if int(n) <= fail {
		s3Error(w, http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.")
		return
	}
	trunc, _ := strconv.Atoi(q.Get("truncate"))
	size, _ := strconv.ParseInt(q.Get("size"), 10, 64)

	ctype := "audio/mpeg"
	header := []byte("ID3\x04\x00\x00\x00\x00\x00\x00")
	if strings.HasSuffix(p, ".mp4") {
		ctype = "video/mp4"
		header = []byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom")
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)

	send := size
	if int(n)-fail <= trunc {
		send = size / 2 // lie about Content-Length, then hang up
	}
	_, _ = w.Write(header)
	_, _ = io.CopyN(w, pattern{}, send-int64(len(header)))
	if send < size {
		if hj, ok := w.(http.Hijacker); ok {
			if c, _, err := hj.Hijack(); err == nil {
				c.Close()
			}
		}
	}
}

func s3Error(w http.ResponseWriter, code int, s3code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(code)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, s3code, msg)
}

func sign(path string, q url.Values) string {
	m := hmac.New(sha256.New, linkKey)
	fmt.Fprint(m, path, q.Get("exp"), q.Get("size"), q.Get("fail"), q.Get("truncate"), q.Get("missing"))
	return hex.EncodeToString(m.Sum(nil))
}

// pattern is an endless, allocation-free byte source for fake media.
type pattern struct{}

func (pattern) Read(b []byte) (int, error) {
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return len(b), nil
}

func uuid() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
