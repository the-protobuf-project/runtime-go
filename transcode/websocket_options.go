package transcode

// websocket_options.go holds the tunables of the WebSocket transport
// (protocol 6.4.10, 6.4.11).

import (
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// Defaults of protocol 6.4.10.
const (
	defaultPingInterval = 30 * time.Second
	defaultIdleTimeout  = 60 * time.Second
	defaultWriteTimeout = 30 * time.Second
)

// Defaults of protocol 6.5.4 and 6.5.6.
const (
	defaultMaxChannels   = 100
	defaultChannelBuffer = 16 << 20
)

// WebSocketOptions are the tunables of a call served over WebSocket. A zero
// field takes its default; a negative duration turns that timer off.
type WebSocketOptions struct {
	// MaxMessageSize is the largest message accepted, fragments counted
	// together. Zero is the request-body limit, 4 MiB by default.
	MaxMessageSize int64

	// PingInterval is how often the server sends a Ping (default 30 s).
	PingInterval time.Duration

	// IdleTimeout is how long no frame may arrive before the client is taken
	// to be gone (default 60 s).
	IdleTimeout time.Duration

	// WriteTimeout is how long one write may take (default 30 s).
	WriteTimeout time.Duration

	// SendQueue is how many outgoing frames may wait before a handler's Send
	// waits. The size is the runtime's to choose; zero is 16.
	SendQueue int

	// RecvBuffer is how many incoming messages may wait before the gateway
	// stops reading. Zero is 8.
	RecvBuffer int

	// MaxChannels is how many channels one connection may have open at once
	// (protocol 6.5.6). Zero is 100.
	MaxChannels int

	// ChannelBuffer is how many bytes of messages a connection of channels may
	// hold that were received and that no handler has taken yet (protocol 6.5.4).
	// Zero is 16 MiB.
	ChannelBuffer int64

	// AllowedOrigins are the origins, besides the request's own host and port,
	// that may open a socket, as "https://app.example.com". Empty by default.
	AllowedOrigins []string
}

// WithWebSocket sets the tunables of the WebSocket transport.
func WithWebSocket(options WebSocketOptions) Option {
	return func(h *Handler) { h.options.WebSocket = options }
}

// socketConfig resolves the options against their defaults.
func (h *Handler) socketConfig() ws.Config {
	o := h.options.WebSocket
	max := o.MaxMessageSize
	if max <= 0 {
		max = h.options.MaxRequestBody
	}
	return ws.Config{
		MaxMessage:   max,
		PingInterval: timer(o.PingInterval, defaultPingInterval),
		IdleTimeout:  timer(o.IdleTimeout, defaultIdleTimeout),
		WriteTimeout: timer(o.WriteTimeout, defaultWriteTimeout),
		SendQueue:    o.SendQueue,
		RecvBuffer:   o.RecvBuffer,
	}
}

// timer resolves one duration: zero is the default, negative is off.
func timer(d, fallback time.Duration) time.Duration {
	switch {
	case d == 0:
		return fallback
	case d < 0:
		return 0
	}
	return d
}
