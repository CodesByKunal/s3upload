// Command simulator plays the partner for local testing:
//
//   - it serves recordings from a fake "partner bucket" behind links that
//     expire, like S3 pre-signed URLs;
//   - it sends the signed webhook, with the same JSON as the assignment.
//
// Scenarios: audio, video, duplicate, partial, expired (or all).
// Audio and video are real 6-second files you can play after they're stored.
// -video-mb N serves an N MB video of filler bytes instead (to try big files).
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

//go:embed samples/consultation-audio.mp3
var sampleAudio []byte

//go:embed samples/consultation-video.mp4
var sampleVideo []byte

var (
	scenario = flag.String("scenario", "all", "audio | video | duplicate | partial | expired | all")
	videoMB  = flag.Int("video-mb", 0, "serve a video of this many MB of filler bytes instead of the playable sample")
	webhook  = flag.String("webhook", "http://localhost:8080/webhooks/consultation-recordings", "our webhook URL")
	listen   = flag.String("listen", ":9100", "where the fake partner bucket listens")
	fileBase = flag.String("file-base", "http://localhost:9100", "how our service reaches the fake partner bucket")
	secret   = flag.String("secret", "local-dev-secret", "shared webhook secret")
	wait     = flag.Duration("wait", 30*time.Second, "keep serving files this long after sending, so downloads can finish")
)

func main() {
	flag.Parse()
	go func() { log.Fatal(http.ListenAndServe(*listen, http.HandlerFunc(serveFile))) }()
	time.Sleep(200 * time.Millisecond)

	run := map[string]func(){
		"audio":     func() { send(newRecording("AUDIO", "AUDIO", time.Hour, "")) },
		"video":     func() { send(newRecording("VIDEO", "VIDEO", time.Hour, "")) },
		"duplicate": duplicate,
		// The first download is cut off half way; the retry succeeds.
		"partial": func() { send(newRecording("PARTIAL", "VIDEO", time.Hour, "cut-first")) },
		// The link died a minute before the webhook arrived.
		"expired": func() { send(newRecording("EXPIRED", "AUDIO", -time.Minute, "")) },
	}
	if *scenario == "all" {
		for _, name := range []string{"audio", "video", "duplicate", "partial", "expired"} {
			log.Printf("--- %s", name)
			run[name]()
		}
	} else if f, ok := run[*scenario]; ok {
		f()
	} else {
		log.Fatalf("unknown scenario %q", *scenario)
	}
	log.Printf("serving files for %s so downloads can finish…", *wait)
	time.Sleep(*wait)
}

// duplicate sends the same webhook three times, like partner retries.
func duplicate() {
	p := newRecording("DUPLICATE", "AUDIO", time.Hour, "")
	for range 3 {
		send(p)
	}
}

var seq atomic.Int64

// newRecording builds a webhook payload (same shape as the assignment) whose
// recordingUrl points at our fake partner bucket.
func newRecording(label, typ string, ttl time.Duration, fault string) map[string]any {
	now := time.Now()
	exp := now.Add(ttl)
	order := fmt.Sprintf("NC-ORD-%s-%s-%02d", now.Format("150405"), label, seq.Add(1))
	ext := map[string]string{"AUDIO": ".mp3", "VIDEO": ".mp4"}[typ]
	path := fmt.Sprintf("%s/%s%s", now.Format("02-Jan-2006"), randomID(), ext)
	q := fmt.Sprintf("exp=%d&fault=%s", exp.UnixMilli(), fault)
	return map[string]any{
		"pharmacyOrderId":             order,
		"myrxReferenceId":             randomID(),
		"status":                      typ + "_RECORDING_AVAILABLE",
		"reason":                      nil,
		"orderCancelCode":             nil,
		"updateTimeMillis":            now.UnixMilli(),
		"doctor":                      nil,
		"callerId":                    nil,
		"maxHoldThresholdReached":     nil,
		"recordingType":               typ,
		"recordingPath":               path,
		"recordingUrl":                *fileBase + "/" + path + "?" + q + "&X-Amz-Signature=" + linkSig(path, q),
		"recordingUrlExpiresAtMillis": exp.UnixMilli(),
	}
}

// send POSTs a signed webhook and prints our service's answer.
func send(p map[string]any) {
	order := p["pharmacyOrderId"].(string)
	m := hmac.New(sha256.New, []byte(*secret))
	m.Write([]byte(order))
	body, _ := json.Marshal(p)
	req, _ := http.NewRequest(http.MethodPost, *webhook, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-order-signature", hex.EncodeToString(m.Sum(nil)))
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		log.Printf("webhook %s: %v", order, err)
		return
	}
	answer, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	log.Printf("webhook %s → HTTP %d %s", order, resp.StatusCode, strings.TrimSpace(string(answer)))
}

// ---- fake partner bucket ----

var key = func() []byte { b := make([]byte, 32); _, _ = rand.Read(b); return b }()
var cut atomic.Bool

func linkSig(path, q string) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(path + "?" + q))
	return hex.EncodeToString(m.Sum(nil))
}

func serveFile(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	q := r.URL.Query()
	plain := "exp=" + q.Get("exp") + "&fault=" + q.Get("fault")
	if !hmac.Equal([]byte(q.Get("X-Amz-Signature")), []byte(linkSig(path, plain))) {
		s3Error(w, path, 403, "SignatureDoesNotMatch")
		return
	}
	if exp, _ := strconv.ParseInt(q.Get("exp"), 10, 64); time.Now().UnixMilli() > exp {
		s3Error(w, path, 403, "AccessDenied: Request has expired")
		return
	}

	var body io.Reader
	var size int64
	switch {
	case strings.HasSuffix(path, ".mp3"):
		body, size = bytes.NewReader(sampleAudio), int64(len(sampleAudio))
		w.Header().Set("Content-Type", "audio/mpeg")
	case *videoMB > 0:
		size = int64(*videoMB) << 20
		body = io.LimitReader(filler{}, size)
		w.Header().Set("Content-Type", "video/mp4")
	default:
		body, size = bytes.NewReader(sampleVideo), int64(len(sampleVideo))
		w.Header().Set("Content-Type", "video/mp4")
	}
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))

	// "cut-first": send half the file once, then drop the connection.
	if q.Get("fault") == "cut-first" && cut.CompareAndSwap(false, true) {
		w.WriteHeader(200)
		_, _ = io.CopyN(w, body, size/2)
		log.Printf("partner bucket: GET %s → 200, but cut off after %d of %d bytes", path, size/2, size)
		if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
			c.Close()
		}
		return
	}
	_, _ = io.Copy(w, body)
	log.Printf("partner bucket: GET %s → 200 (%d bytes)", path, size)
}

func s3Error(w http.ResponseWriter, path string, code int, msg string) {
	log.Printf("partner bucket: GET %s → %d %s", path, code, msg)
	w.WriteHeader(code)
	fmt.Fprintf(w, "<Error><Message>%s</Message></Error>", msg)
}

type filler struct{}

func (filler) Read(b []byte) (int, error) {
	for i := range b {
		b[i] = byte(i)
	}
	return len(b), nil
}

func randomID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
