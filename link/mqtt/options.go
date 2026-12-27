package mqtt

import (
	"crypto/tls"
	"fmt"
	"net/url"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Defaults of api.md section 7.3.
const (
	// DefaultUnitSize is C when none is given: a message of the default
	// max_message and its largest header is not fragmented.
	DefaultUnitSize = 1100
	// DefaultInflight is N when none is given.
	DefaultInflight = 16
	// DefaultKeepAlive is the keep-alive in seconds when none is given.
	DefaultKeepAlive = 60
	// DefaultMaxLinks bounds the links that a host starts from received topics.
	DefaultMaxLinks = 256
)

// Option configures [Connect] and [Listen]. Everything that spec.md 4.7 fixes
// (QoS 1, Clean Start 1, no session expiry, no retained message, no will, the
// properties) has no option.
type Option func(*options)

type options struct {
	brokers   []string
	clientID  string
	deviceID  string
	prefix    string
	keepAlive uint16
	tls       *tls.Config
	username  string
	password  []byte
	unitSize  int
	inflight  int
	handOver  int
	minWait   time.Duration
	maxWait   time.Duration
	timeout   time.Duration
	devices   []string
	maxLinks  int
	onEvent   func(Event)
	stats     *Stats
	require   transport.Bits
}

// WithBroker adds the URL of a broker: tcp://host:port or tls://host:port
// (mqtt, mqtts and ssl are accepted as the same). Several are tried in turn at
// each attempt. The schemes ws and wss are not built: they are [link.ErrUnsupported].
func WithBroker(rawurl string) Option {
	return func(o *options) { o.brokers = append(o.brokers, rawurl) }
}

// WithClientID sets the MQTT client identifier. A device defaults to its
// device_id, so that a second connection with it takes the first over (0x8E).
func WithClientID(id string) Option { return func(o *options) { o.clientID = id } }

// WithDeviceID names the device (required for [Connect]; ignored by [Listen]).
func WithDeviceID(id string) Option { return func(o *options) { o.deviceID = id } }

// WithPrefix sets the first levels of the topics, the same at both ends; the
// default is [DefaultPrefix].
func WithPrefix(p string) Option { return func(o *options) { o.prefix = p } }

// WithKeepAlive sets the keep-alive in seconds; the broker may override it.
func WithKeepAlive(seconds uint16) Option { return func(o *options) { o.keepAlive = seconds } }

// WithTLS gives the TLS configuration for a tls broker. The caller builds it;
// Link never reads a certificate.
func WithTLS(c *tls.Config) Option { return func(o *options) { o.tls = c } }

// WithCredentials gives the user name and password of CONNECT; they are passed on and not kept.
func WithCredentials(user string, password []byte) Option {
	return func(o *options) { o.username, o.password = user, password }
}

// WithUnitSize sets C of spec.md 4.7; below 20 the start is refused with
// [link.ErrInvalidArgument].
func WithUnitSize(c int) Option { return func(o *options) { o.unitSize = c } }

// WithInflight sets N of spec.md 4.7, 1 to 64; the Receive Maximum of the broker can lower it.
func WithInflight(n int) Option { return func(o *options) { o.inflight = n } }

// WithHandOver sets the units the hand-over holds, 1 to 64: the Receive Maximum of CONNECT.
func WithHandOver(n int) Option { return func(o *options) { o.handOver = n } }

// WithReconnect sets the shortest and the longest wait between attempts; the
// wait doubles from the shortest. The defaults are 1 s and 60 s.
func WithReconnect(shortest, longest time.Duration) Option {
	return func(o *options) { o.minWait, o.maxWait = shortest, longest }
}

// WithTimeout sets how long a dial, a CONNECT, a SUBSCRIBE or a PUBACK may take; the default is 10 s.
func WithTimeout(d time.Duration) Option { return func(o *options) { o.timeout = d } }

// WithDevices lists the devices that a host serves: it subscribes to each
// from-device topic and not to the wildcard. [Host.Open] takes only these.
func WithDevices(ids ...string) Option {
	return func(o *options) { o.devices = append(o.devices, ids...) }
}

// WithMaxLinks bounds the links that a host starts from received topics; the default is [DefaultMaxLinks].
func WithMaxLinks(n int) Option { return func(o *options) { o.maxLinks = n } }

// WithOnEvent sets a function that is told what happens on the connection. It
// runs on goroutines of the binding and must not block.
func WithOnEvent(f func(Event)) Option { return func(o *options) { o.onEvent = f } }

// WithStats gives the counters that the binding updates.
func WithStats(s *Stats) Option { return func(o *options) { o.stats = s } }

// WithRequire names the facts the caller requires; this binding is not Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// collect applies the options and checks them, the same way for every entry point.
func collect(device bool, opts []Option) (options, error) {
	o := options{prefix: DefaultPrefix, keepAlive: DefaultKeepAlive, unitSize: DefaultUnitSize, inflight: DefaultInflight,
		handOver: DefaultInflight, minWait: time.Second, maxWait: time.Minute, timeout: 10 * time.Second, maxLinks: DefaultMaxLinks,
		stats: &Stats{}}
	for _, f := range opts {
		f(&o)
	}
	bad := func(format string, a ...any) (options, error) {
		return o, fmt.Errorf("link/mqtt: "+format+": %w", append(a, link.ErrInvalidArgument)...)
	}
	switch {
	case o.unitSize < MinUnit:
		return bad("unit size %d is below %d", o.unitSize, MinUnit)
	case o.inflight < 1 || o.inflight > MaxInflight, o.handOver < 1 || o.handOver > MaxInflight:
		return bad("in-flight limit %d and hand-over %d must be 1 to %d", o.inflight, o.handOver, MaxInflight)
	case !ValidPrefix(o.prefix):
		return bad("prefix %q", o.prefix)
	case len(o.brokers) == 0:
		return bad("no broker address")
	case device && !ValidDeviceID(o.deviceID):
		return bad("device_id %q", o.deviceID)
	case o.minWait <= 0 || o.maxWait < o.minWait:
		return bad("reconnect waits %v and %v", o.minWait, o.maxWait)
	}
	for _, id := range o.devices {
		if !ValidDeviceID(id) {
			return bad("device_id %q", id)
		}
	}
	for _, b := range o.brokers {
		if _, err := brokerAddress(b); err != nil {
			return o, err
		}
	}
	return o, transport.Check(facts(o.unitSize), o.require)
}

// facts are the facts of this binding: whole units, an intact payload, order, and no promise of arrival.
func facts(unit int) transport.Facts {
	return transport.Facts{MTU: unit, Boundaries: true, Integrity: true, Ordered: true}
}

type brokerAddr struct {
	hostport string
	tls      bool
	host     string
}

// brokerAddress reads the URL of a broker.
func brokerAddress(raw string) (brokerAddr, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return brokerAddr{}, fmt.Errorf("link/mqtt: broker address %q: %w", raw, link.ErrInvalidArgument)
	}
	a := brokerAddr{host: u.Hostname()}
	port := u.Port()
	switch u.Scheme {
	case "tcp", "mqtt":
		a.tls, port = false, orDefault(port, "1883")
	case "tls", "mqtts", "ssl":
		a.tls, port = true, orDefault(port, "8883")
	case "ws", "wss":
		return a, fmt.Errorf("link/mqtt: the scheme %s is not built: %w", u.Scheme, link.ErrUnsupported)
	default:
		return a, fmt.Errorf("link/mqtt: broker scheme %q: %w", u.Scheme, link.ErrInvalidArgument)
	}
	a.hostport = u.Hostname() + ":" + port
	return a, nil
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}
