package link

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Defaults of the layer above the core.
const (
	// DefaultStreamWindow is the stream window of a zero Config (open question 12).
	DefaultStreamWindow = 4
	// DefaultDeadline is the deadline of a call whose context and Method have none.
	DefaultDeadline = 10 * time.Second
	// DefaultSubscribeBuffer is the queue of one subscription.
	DefaultSubscribeBuffer = 16
	// MaxDeadline is the longest deadline_ms the wire carries (spec.md 7.4), 2097151 ms.
	MaxDeadline = 2097151 * time.Millisecond
)

// Validate returns [ErrInvalidArgument], naming the setting, for a value that the
// core or this layer refuses. Start validates again against the facts of the
// transport, so a Config that passes here can still be refused there.
func (c Config) Validate() error {
	r, err := c.resolved()
	if err != nil {
		return err
	}
	facts := core.Facts{MTU: 244, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}
	_, err = core.New(r.coreConfig(), facts, r.Nonce, discard{})
	return err
}

// resolved returns c with every default filled in and the settings of this layer checked.
func (c Config) resolved() (Config, error) {
	bad := func(what string, v any) error {
		return fmt.Errorf("%w: %s %v", ErrInvalidArgument, what, v)
	}
	switch {
	case c.StreamWindow < NoStreaming || c.StreamWindow > 15:
		return c, bad("stream window is not -1, 0 or 1..15:", c.StreamWindow)
	case c.AckTimeout < 0 || c.Reassembly < 0 || c.SetupTimeout < 0 || c.Deadline < 0:
		return c, bad("a timeout is negative:", c.Deadline)
	case c.SubscribeBuffer < 0:
		return c, bad("subscribe buffer is negative:", c.SubscribeBuffer)
	}
	if c.StreamWindow == 0 {
		c.StreamWindow = DefaultStreamWindow
	}
	if len(c.Codecs) == 0 {
		c.Codecs = []Codec{Raw}
	}
	seen := map[uint8]bool{}
	for _, k := range c.Codecs {
		if k == nil || seen[k.ID()] {
			return c, bad("codecs are not distinct and non-nil:", len(c.Codecs))
		}
		seen[k.ID()] = true
	}
	if c.Nonce == nil {
		c.Nonce = randomNonce
	}
	if c.Clock == nil {
		c.Clock = monotonic()
	}
	c.Deadline = orElse(c.Deadline, DefaultDeadline)
	if c.SubscribeBuffer == 0 {
		c.SubscribeBuffer = DefaultSubscribeBuffer
	}
	return c, nil
}

func orElse(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// coreConfig is the part of a resolved Config that the core reads.
func (c Config) coreConfig() core.Config {
	ids := make([]uint8, len(c.Codecs))
	for i, k := range c.Codecs {
		ids[i] = k.ID()
	}
	window := c.StreamWindow
	if window == NoStreaming {
		window = 0
	}
	return core.Config{MaxPacket: c.MaxPacket, Channels: c.Channels, MaxMessage: c.MaxMessage,
		RxSlots: c.RxSlots, TxSlots: c.TxSlots, MaxCalls: c.MaxCalls, FragWindow: c.FragWindow,
		AckTimeoutMs: ceilMs(c.AckTimeout), Retries: c.Retries, ReassemblyTimeoutMs: ceilMs(c.Reassembly),
		SetupTimeoutMs: ceilMs(c.SetupTimeout), NamesCount: c.Names.Count, NamesDigests: c.Names.Digests,
		SchemaDigest: c.SchemaDigest, Codecs: ids, StreamWindow: window, Security: c.Security}
}

// ceilMs is d in whole milliseconds, rounded up.
func ceilMs(d time.Duration) int {
	return int((d + time.Millisecond - 1) / time.Millisecond)
}

// randomNonce is the default nonce source: four random bytes, never 0.
func randomNonce() uint32 {
	var b [4]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			panic("link: no random source: " + err.Error())
		}
		if n := binary.LittleEndian.Uint32(b[:]); n != 0 {
			return n
		}
	}
}

// monotonic is the default clock: milliseconds since it was made, plus one so that it is never 0.
func monotonic() func() uint64 {
	start := time.Now()
	return func() uint64 { return uint64(time.Since(start)/time.Millisecond) + 1 }
}

// discard is the listener of a dry run.
type discard struct{}

func (discard) OnMessage(core.Message) error { return nil }
func (discard) OnRequest(core.Request) error { return nil }
func (discard) OnItem(core.Item) error       { return nil }
func (discard) OnResult(core.Completion)     {}
func (discard) OnEvent(core.Event)           {}
