package mqtt

import "sync/atomic"

// EventKind is the kind of one [Event].
type EventKind uint8

// The events that the binding reports (spec.md 4.7: "tells the application").
const (
	// EventUp: a connection reached transport up.
	EventUp EventKind = iota + 1
	// EventDown: the connection ended; Code is the DISCONNECT reason code when the broker sent one.
	EventDown
	// EventRefused: an attempt failed before transport up; Code is the CONNACK, SUBACK or DISCONNECT reason code (0x82 for a Receive Maximum of 0, 0xA2 for a host with no list and no wildcard, 0x95 for a unit size below 20), and Err says more.
	EventRefused
	// EventPubackRejected: a PUBACK with a reason code of 0x80 or more; the unit is lost and Link repairs it.
	EventPubackRejected
	// EventTakenOver: the broker sent 0x8E (session taken over); the binding does not reconnect.
	EventTakenOver
)

// Event is one thing the binding tells the application.
type Event struct {
	Kind EventKind
	Code byte  // the MQTT 5 reason code, 0 when there is none
	Err  error // what failed, when something did
}

// Stats are the counters of a binding, safe to read at any time.
type Stats struct {
	Ups             atomic.Uint64 // connections that reached transport up
	Downs           atomic.Uint64 // connections that ended after transport up
	Refused         atomic.Uint64 // attempts that failed before transport up
	PubackRejected  atomic.Uint64 // PUBACKs of 0x80 or more
	LastPubackCode  atomic.Uint32 // the last such code
	Ignored         atomic.Uint64 // received units that no link took: another topic, no link, the bound reached
	Published       atomic.Uint64 // PUBLISH packets written
	Received        atomic.Uint64 // units given to a link
	DiscardedAtDown atomic.Uint64 // units the link made but the binding did not send because the connection was gone
}
