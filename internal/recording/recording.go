// Package recording holds the domain types shared by the webhook, the store
// and the workers.
package recording

import "time"

// Status is the lifecycle state of a recording.
//
//	RECEIVED ──claim──▶ DOWNLOADING ──ok──▶ STORED
//	    ▲                   │
//	    └──transient error──┤ (backoff, while the link is still valid)
//	                        ├──permanent error──▶ FAILED
//	                        └──link expired─────▶ EXPIRED
//
// FAILED and EXPIRED are terminal for the worker; an operator (or a fresh
// webhook with a newer link) can move them back to RECEIVED.
type Status string

const (
	StatusReceived    Status = "RECEIVED"
	StatusDownloading Status = "DOWNLOADING"
	StatusStored      Status = "STORED"
	StatusFailed      Status = "FAILED"
	StatusExpired     Status = "EXPIRED"
)

// Type is the kind of consultation recording.
type Type string

const (
	TypeAudio Type = "AUDIO"
	TypeVideo Type = "VIDEO"
)

// Recording is one row of the recordings table.
type Recording struct {
	ID              int64
	PharmacyOrderID string
	MyrxReferenceID string
	Type            Type
	Status          Status
	SourcePath      string
	SourceURL       string // pre-signed; cleared once the row is terminal
	URLExpiresAt    time.Time
	EventUpdatedAt  time.Time
	Attempts        int
	NextAttemptAt   time.Time
	LeaseExpiresAt  *time.Time
	LastError       string
	S3Bucket        string
	S3Key           string
	SizeBytes       *int64
	ContentType     string
	SHA256          string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	StoredAt        *time.Time
}

// StoredObject describes a recording that was copied into our bucket.
type StoredObject struct {
	Bucket      string
	Key         string
	SizeBytes   int64
	ContentType string
	SHA256      string
}

// Event is a validated webhook delivery.
type Event struct {
	PharmacyOrderID string
	MyrxReferenceID string
	Type            Type
	SourcePath      string
	SourceURL       string
	URLExpiresAt    time.Time
	EventUpdatedAt  time.Time
	// ExpiredOnArrival is set when the link is already (nearly) expired when
	// the webhook arrives. The row is recorded as EXPIRED so it shows up in
	// alerts instead of silently disappearing.
	ExpiredOnArrival bool
}

// ReceiveResult says what Store.Receive did with an event.
type ReceiveResult string

const (
	// ReceiveCreated: first delivery, a new row was queued.
	ReceiveCreated ReceiveResult = "created"
	// ReceiveDuplicate: the order is already known and in progress or stored.
	ReceiveDuplicate ReceiveResult = "duplicate"
	// ReceiveRefreshed: a previously FAILED/EXPIRED row got a newer link and
	// was queued again.
	ReceiveRefreshed ReceiveResult = "refreshed"
	// ReceiveConflict: the order is known but the payload disagrees
	// (e.g. AUDIO vs VIDEO). Nothing was changed; this needs a human.
	ReceiveConflict ReceiveResult = "conflict"
)
