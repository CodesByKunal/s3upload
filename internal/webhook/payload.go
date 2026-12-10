package webhook

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/codesbykunal/s3upload/internal/recording"
)

// Payload is the JSON body the partner sends. Fields we don't use (doctor,
// callerId, reason, ...) are ignored; unknown fields are allowed so the
// partner can add fields without breaking us.
type Payload struct {
	PharmacyOrderID             string  `json:"pharmacyOrderId"`
	MyrxReferenceID             string  `json:"myrxReferenceId"`
	Status                      string  `json:"status"`
	UpdateTimeMillis            int64   `json:"updateTimeMillis"`
	RecordingType               string  `json:"recordingType"`
	RecordingPath               string  `json:"recordingPath"`
	RecordingURL                string  `json:"recordingUrl"`
	RecordingURLExpiresAtMillis int64   `json:"recordingUrlExpiresAtMillis"`
	Reason                      *string `json:"reason"`
}

// orderIDPattern keeps the id safe to use inside an S3 key and in logs.
var orderIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

var statusToType = map[string]recording.Type{
	"AUDIO_RECORDING_AVAILABLE": recording.TypeAudio,
	"VIDEO_RECORDING_AVAILABLE": recording.TypeVideo,
}

var expectedExt = map[recording.Type]string{
	recording.TypeAudio: ".mp3",
	recording.TypeVideo: ".mp4",
}

// HostPolicy decides which recordingUrl hosts we are willing to fetch from.
// It is the SSRF guard: since the signature only covers pharmacyOrderId, the
// URL itself is not authenticated and must be checked independently.
type HostPolicy struct {
	Allowed       []string
	AllowInsecure bool
}

func (p HostPolicy) Check(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("recordingUrl is not a valid URL")
	}
	switch {
	case u.Scheme == "https":
	case u.Scheme == "http" && p.AllowInsecure:
	default:
		return nil, fmt.Errorf("recordingUrl must use https")
	}
	if u.User != nil {
		return nil, fmt.Errorf("recordingUrl must not contain credentials")
	}
	if u.Host == "" {
		return nil, fmt.Errorf("recordingUrl has no host")
	}
	if !p.allowed(u) {
		return nil, fmt.Errorf("recordingUrl host %q is not allowed", u.Hostname())
	}
	return u, nil
}

func (p HostPolicy) allowed(u *url.URL) bool {
	host := strings.ToLower(u.Host)       // may include :port
	name := strings.ToLower(u.Hostname()) // without port
	for _, a := range p.Allowed {
		a = strings.ToLower(a)
		switch {
		case strings.HasPrefix(a, "."):
			if strings.HasSuffix(name, a) {
				return true
			}
		case a == host:
			return true
		case a == name && u.Port() == "":
			return true
		}
	}
	return false
}

// ValidationError is returned for payloads that will never become valid on a
// retry. The handler answers 400 so we don't invite pointless retries.
type ValidationError struct{ msg string }

func (e *ValidationError) Error() string { return e.msg }

func invalid(format string, a ...any) error {
	return &ValidationError{msg: fmt.Sprintf(format, a...)}
}

// IsValidation reports whether err is a ValidationError.
func IsValidation(err error) bool {
	var v *ValidationError
	return errors.As(err, &v)
}

// Validate checks a payload whose signature has already been verified and
// converts it into an Event.
func (p Payload) Validate(policy HostPolicy, now time.Time, safety time.Duration) (recording.Event, error) {
	var ev recording.Event
	if !orderIDPattern.MatchString(p.PharmacyOrderID) {
		return ev, invalid("pharmacyOrderId has an unexpected format")
	}
	typ, ok := statusToType[p.Status]
	if !ok {
		return ev, invalid("unsupported status %q", p.Status)
	}
	if recording.Type(p.RecordingType) != typ {
		return ev, invalid("recordingType %q does not match status %q", p.RecordingType, p.Status)
	}
	if p.RecordingURL == "" {
		return ev, invalid("recordingUrl is required")
	}
	u, err := policy.Check(p.RecordingURL)
	if err != nil {
		return ev, invalid("%s", err.Error())
	}
	// The file extension in the URL path (or recordingPath) should match the
	// type. A mismatch is a strong hint the payload is wrong.
	path := p.RecordingPath
	if path == "" {
		path = u.Path
	}
	if !strings.HasSuffix(strings.ToLower(path), expectedExt[typ]) {
		return ev, invalid("recording file %q is not %s", path, expectedExt[typ])
	}
	if p.RecordingURLExpiresAtMillis <= 0 {
		return ev, invalid("recordingUrlExpiresAtMillis is required")
	}
	ev = recording.Event{
		PharmacyOrderID: p.PharmacyOrderID,
		MyrxReferenceID: p.MyrxReferenceID,
		Type:            typ,
		SourcePath:      path,
		SourceURL:       p.RecordingURL,
		URLExpiresAt:    time.UnixMilli(p.RecordingURLExpiresAtMillis).UTC(),
	}
	if p.UpdateTimeMillis > 0 {
		ev.EventUpdatedAt = time.UnixMilli(p.UpdateTimeMillis).UTC()
	} else {
		ev.EventUpdatedAt = now.UTC()
	}
	ev.ExpiredOnArrival = !now.Add(safety).Before(ev.URLExpiresAt)
	return ev, nil
}
