package soak

import (
	"encoding/binary"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Plan says how many messages each direction carries on each of its channels:
// four of acknowledged publishes, four of calls, two of each stream shape. Both
// directions run at once, so the whole run is Messages.
type Plan struct {
	Pubs   int // acknowledged publishes on each of four channels
	Calls  int // calls on each of four channels
	Client int // items of each of two client streams
	Server int // items of each of two server streams
	Bidi   int // items each way of each of two bidi streams
}

// Standard is the plan of milestone M4: 10,000 messages in all.
func Standard() Plan { return Plan{Pubs: 400, Calls: 250, Client: 350, Server: 350, Bidi: 250} }

// Small is a plan of 600 messages, for a socket or a pty.
func Small() Plan { return Plan{Pubs: 25, Calls: 15, Client: 20, Server: 20, Bidi: 15} }

// Messages is the number of messages of a run of the plan.
func (p Plan) Messages() int {
	return 2 * (4*p.Pubs + 4*p.Calls + 2*p.Client + 2*p.Server + 4*p.Bidi)
}

// The channels, topics and methods of the workload: each has a channel of its own.
var (
	topics  [4]link.Topic
	methods [4]link.Method
	client  [2]link.Method
	server  [2]link.Method
	bidi    [2]link.Method
)

func init() {
	id, ch := 32, 1
	next := func() (int, int) { id++; ch++; return id - 1, ch - 1 }
	for i := range topics {
		a, b := next()
		topics[i] = link.Topic{ID: a, Channel: b, Acknowledged: true}
	}
	for _, set := range [][]link.Method{methods[:], client[:], server[:], bidi[:]} {
		for i := range set {
			a, b := next()
			set[i] = link.Method{ID: a, Channel: b, Deadline: time.Minute}
		}
	}
}

// Config returns a configuration that fits the workload: fifteen channels, sixteen
// slots, a table of 40 names (the workload uses 18), and retries and timeouts for a bad wire. A caller
// changes what it needs after the call.
func Config() link.Config {
	c := link.NewConfig(link.WithNames(link.Names{Count: 40}, 0), link.WithChannels(15),
		link.WithSlots(16, 16), link.WithMaxCalls(12), link.WithTimeouts(10*time.Millisecond, 0, 0))
	c.Retries = 60
	return c
}

// HarshConfig is [Config] with a fragment window of one, for a wire that loses, delays
// and reorders a tenth of its units. With a larger window a fragment that overtakes
// or outlives the first one finds no slot and the message is answered BUSY (spec.md
// 6.2); nine such answers in a row end it with RESOURCE_EXHAUSTED, or, for a REPLY,
// leave the caller to wait for its deadline (6.6). Measured over the standard plan:
// about 1300 BUSY on each side with the default window, none with one, and one run in
// thirty lost a call or a stream to it. The window of the other tests is untouched.
func HarshConfig() link.Config {
	c := Config()
	link.WithFragWindow(1)(&c)
	return c
}

// payload is the message i of a kind: its number, then bytes that depend on both,
// from 4 to 484 bytes so that some messages are fragmented.
func payload(kind byte, i int) []byte {
	b := make([]byte, 4+(i%5)*120)
	binary.BigEndian.PutUint32(b, uint32(i))
	for j := 4; j < len(b); j++ {
		b[j] = byte(i+j) ^ kind
	}
	return b
}

// number reads the number of a payload; -1 for one that is too short.
func number(b []byte) int {
	if len(b) < 4 {
		return -1
	}
	return int(binary.BigEndian.Uint32(b))
}
