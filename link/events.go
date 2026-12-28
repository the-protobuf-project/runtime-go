package link

import "github.com/the-protobuf-project/runtime-go/link/core"

// EventKind is the kind of one [Event].
type EventKind uint8

// The events of a link. A slow reader can miss one: read [Link.State] for facts.
const (
	EventOpen            EventKind = iota + 1 // the session is OPEN; Count is the agreed id count
	EventSessionLost                          // Cause says why; in-flight calls ended UNAVAILABLE
	EventNamesDiffer                          // the tables differ: no application id is usable
	EventSchemasDiffer                        // the schema digests differ; Link continues
	EventIncompatible                         // no common link version
	EventNoCommonCodec                        // no common codec: a payload cannot be sent
	EventSetupRefused                         // ESTABLISHED, never OPEN; Status is the refusal
	EventTransportFault                       // the transport failed; the next Up starts a new session
	EventSecurityRefused                      // a handshake was refused, given or received; Status is the refusal (spec.md sections 8.6, 10.3)
	EventSecurityDiffers                      // this side is protected and the peer's HELLO says it is not (spec.md section 8.2)
	EventTraceFault                           // the hook of the call tracing panicked; the panic was contained and the link goes on
)

// Event is one notice of a link.
type Event struct {
	Kind   EventKind
	Cause  core.LostCause // EventSessionLost
	Status Code           // EventSetupRefused, EventSecurityRefused
	Count  int            // EventOpen
}

// Counters is a snapshot of the 39 local counters of spec.md section 3.6.
type Counters = core.Counters
