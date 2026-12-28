package link

import (
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// NoStreaming is the value of [Config.StreamWindow] that turns streaming off.
const NoStreaming = -1

// Names is the table of ids of this side (spec.md section 9.3).
type Names struct {
	Count   int      // entries in the table, n
	Digests []uint32 // d(0)..d(n): n+1 values, or none when there is no table
}

// Config holds the settings of one link: the fields of tpp_link_config that a Go
// program needs. The zero value is a valid configuration of the defaults of
// spec.md sections 6.5 and 13; build one with [NewConfig] or fill the fields.
// Generated code gives the Names, the SchemaDigest and the stream window of its
// table; a program gives the rest.
type Config struct {
	MaxPacket    int // largest packet this side receives, >= 20, default 244
	Channels     int // channels 0..Channels-1, 1..16, default 4
	MaxMessage   int // largest payload, 1..65535, default 1024
	RxSlots      int // reassembly slots, default 2
	TxSlots      int // transmit slots, default 2
	MaxCalls     int // entries in each of the two call tables, default 4
	FragWindow   int // W of spec.md 6.1: fragments the peer may have outstanding, 1..255, default 8
	StreamWindow int // items of one stream this side accepts beyond those consumed, 1..15, default 4, [NoStreaming]
	AckTimeout   time.Duration
	Retries      int
	Reassembly   time.Duration
	SetupTimeout time.Duration
	Names        Names
	SchemaDigest uint32
	// Codecs this side decodes and encodes, most preferred first, 1..8. The
	// codec of each direction is the first of the sender's list that the receiver
	// has (spec.md section 9.2). Default: Raw.
	Codecs []Codec
	// Nonce is the source of the nonces; default crypto/rand, never 0. A platform
	// with no random source gives a counter that survives a restart.
	Nonce core.NonceSource
	// Clock is a monotonic clock in milliseconds, never 0; default time since start.
	Clock func() uint64
	// Deadline is the deadline of a call whose context and Method have none; default 10 s.
	// A longer one than [MaxDeadline] is MaxDeadline.
	Deadline time.Duration
	// SubscribeBuffer is the size of the queue of one subscription, default 16.
	SubscribeBuffer int
	// Security, when set, makes this side a required side of spec.md section 10: the
	// session runs the handshake with the pre-shared key and every packet after it
	// is sealed. It is off (nil) by default, and a link without it behaves as it did
	// before. A link with Security that cannot be protected is not started, and a
	// peer that cannot be protected never opens a session: the link tells it with
	// [EventSecurityRefused] or [EventSecurityDiffers] and never falls back to plain
	// packets. See [Security] for the interface of the primitives, which an
	// application supplies (package link/crypto has one).
	//
	// Link's own way of combining the standard parts needs an independent review
	// before a product relies on it (spec.md section 10.8).
	Security *Security
	// Trace is the hook of the call tracing and TraceMask the groups of events
	// it gets; see [WithTrace]. Off by default.
	Trace     trace.Tracer
	TraceMask trace.Mask
}

// Security is the security configuration: the provider of the primitives, the
// key_id of this side and the lookup of pre-shared keys (spec.md section 10).
type Security = core.Security

// Crypto is the interface of the primitives that the application supplies.
type Crypto = core.Crypto

// KeyLookup finds the pre-shared key of a key_id.
type KeyLookup = core.KeyLookup

// Option changes one setting of a [Config].
type Option func(*Config)

// NewConfig returns the defaults with opts applied.
func NewConfig(opts ...Option) Config {
	var c Config
	for _, o := range opts {
		o(&c)
	}
	return c
}

// WithMaxPacket sets the largest packet this side receives.
func WithMaxPacket(n int) Option { return func(c *Config) { c.MaxPacket = n } }

// WithMaxMessage sets the largest payload of one message.
func WithMaxMessage(n int) Option { return func(c *Config) { c.MaxMessage = n } }

// WithChannels sets the number of channels, 1..16.
func WithChannels(n int) Option { return func(c *Config) { c.Channels = n } }

// WithSlots sets the reassembly and the transmit slots.
func WithSlots(rx, tx int) Option { return func(c *Config) { c.RxSlots, c.TxSlots = rx, tx } }

// WithMaxCalls sets the size of each of the two call tables.
func WithMaxCalls(n int) Option { return func(c *Config) { c.MaxCalls = n } }

// WithFragWindow sets W, the fragments the peer may have outstanding.
func WithFragWindow(w int) Option { return func(c *Config) { c.FragWindow = w } }

// WithStreamWindow sets the stream window, 1..15, or [NoStreaming].
func WithStreamWindow(w int) Option { return func(c *Config) { c.StreamWindow = w } }

// WithTimeouts sets the retransmission, reassembly and setup timeouts; 0 keeps a default.
func WithTimeouts(ack, reassembly, setup time.Duration) Option {
	return func(c *Config) { c.AckTimeout, c.Reassembly, c.SetupTimeout = ack, reassembly, setup }
}

// WithNames sets the table of this side and the digest of its schemas.
func WithNames(n Names, schema uint32) Option {
	return func(c *Config) { c.Names, c.SchemaDigest = n, schema }
}

// WithCodecs sets the codecs of this side, most preferred first.
func WithCodecs(codecs ...Codec) Option { return func(c *Config) { c.Codecs = codecs } }

// WithSubscribeBuffer sets the queue of one subscription; a full one answers BUSY.
func WithSubscribeBuffer(n int) Option { return func(c *Config) { c.SubscribeBuffer = n } }

// WithDeadline sets the deadline of a call whose context and Method have none.
func WithDeadline(d time.Duration) Option { return func(c *Config) { c.Deadline = d } }

// WithNonce sets the source of the nonces.
func WithNonce(n core.NonceSource) Option { return func(c *Config) { c.Nonce = n } }

// WithSecurity makes this side a required side (spec.md section 10); nil keeps it off.
func WithSecurity(s *Security) Option { return func(c *Config) { c.Security = s } }

// WithClock sets the clock, in milliseconds of a monotonic clock, never 0.
func WithClock(now func() uint64) Option { return func(c *Config) { c.Clock = now } }
