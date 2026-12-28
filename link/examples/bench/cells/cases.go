// Package cells holds what the Bench service does at each layer: the host's operation of every case
// (the generated typed API, or the raw call on bytes that were encoded once), the device's handlers at both
// layers, and the timing of the codec alone (docs/benchmarks.md, sections 3 and 4 of the link repository).
package cells

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	host "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/host/tpp/bench/v1/link"
)

// Items is the number of items of a stream call of the cases feed.N and sink.N.
const Items = 1000

// Kind is the shape of a case.
type Kind int

// The kinds of a case: a unary echo, a server stream, a client stream.
const (
	Echo Kind = iota
	Feed
	Sink
)

// Case is a case of benchmarks.md, section 3, parsed from its name: Kind and the data length N, and Reading
// when the device publishes a reading in the background (echo.12.reading250).
type Case struct {
	Kind    Kind
	N       int
	Reading bool
}

// ParseCase reads echo.N, feed.N, sink.N and echo.12.reading250; N is 0 to 1024.
func ParseCase(name string) (Case, error) {
	parts := strings.Split(name, ".")
	kinds := map[string]Kind{"echo": Echo, "feed": Feed, "sink": Sink}
	k, ok := kinds[parts[0]]
	if !ok || len(parts) < 2 || len(parts) > 3 {
		return Case{}, fmt.Errorf("unknown case %q", name)
	}
	n, err := strconv.Atoi(parts[1])
	if err != nil || n < 0 || n > 1024 {
		return Case{}, fmt.Errorf("case %q: the data length must be 0 to 1024", name)
	}
	c := Case{Kind: k, N: n}
	if len(parts) == 3 {
		if k != Echo || n != 12 || parts[2] != "reading250" {
			return Case{}, fmt.Errorf("unknown case %q", name)
		}
		c.Reading = true
	}
	return c, nil
}

// Name is the name of the case as the result file writes it.
func (c Case) Name() string {
	s := [...]string{"echo", "feed", "sink"}[c.Kind] + "." + strconv.Itoa(c.N)
	if c.Reading {
		s += ".reading250"
	}
	return s
}

// Streams reports whether the case is a stream call.
func (c Case) Streams() bool { return c.Kind != Echo }

// BytesPerOp is the payload bytes of one operation: both ways for an echo, one way for the items of a stream.
func (c Case) BytesPerOp() int64 {
	if c.Kind == Echo {
		return int64(2 * c.N)
	}
	return int64(Items * c.N)
}

// ItemsPerOp is the number of items of one operation, 0 for a call.
func (c Case) ItemsPerOp() int {
	if c.Streams() {
		return Items
	}
	return 0
}

// The descriptors of the methods and of the topic, for the raw layer: the same ids, channels and deadlines
// as the generated code, taken from its constants.
var (
	echoMethod = link.Method{ID: host.BenchEchoDataID, Channel: host.BenchEchoDataChannel, Deadline: host.BenchEchoDataDeadline}
	feedMethod = link.Method{ID: host.BenchFeedItemsID, Channel: host.BenchFeedItemsChannel, Deadline: host.BenchFeedItemsDeadline}
	sinkMethod = link.Method{ID: host.BenchSinkItemsID, Channel: host.BenchSinkItemsChannel, Deadline: host.BenchSinkItemsDeadline}
	readTopic  = link.Topic{ID: host.BenchPublishReadingID, Channel: host.BenchPublishReadingChannel, Acknowledged: host.BenchPublishReadingAcknowledged}
)

// fill returns n bytes of a fixed pattern, the data of every message.
func fill(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251 + 1)
	}
	return b
}

// noTime is the first-item time of an operation that has none.
const noTime = time.Duration(0)
