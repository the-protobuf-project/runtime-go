package transcode

// channels_opening.go is what a connection does with an `open` (protocol 6.5.3),
// and how it answers one it refuses.

import (
	"context"
	"net/http"
	"net/url"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// open starts a channel, or refuses it with a status on its number.
func (c *chanConn) open(f chanFrame) (int, string) {
	if f.n <= c.last {
		return ws.CloseProtocol, "channel number is not larger than the last"
	}
	c.last = f.n // A refused open uses its number up.
	domain := c.h.domain

	o, err := parseOpen(f.value)
	var u *url.URL
	if err != nil {
		c.refuse(f.n, nil, apierr.MalformedChannelFrame(domain, ""))
		return 0, ""
	}
	if u, err = url.ParseRequestURI(o.path); err != nil {
		c.refuse(f.n, nil, apierr.MalformedChannelFrame(domain, ""))
		return 0, ""
	}
	if name := forbiddenMetadata(o.metadata); name != "" {
		c.refuse(f.n, nil, apierr.MetadataNotAllowed(name, domain, ""))
		return 0, ""
	}

	c.mu.Lock()
	switch {
	case c.closing:
		c.mu.Unlock()
		c.refuse(f.n, nil, apierr.ShuttingDown(domain, ""))
		return 0, ""
	case len(c.chans) >= c.maxChannels:
		c.mu.Unlock()
		c.refuse(f.n, nil, apierr.TooManyChannels(domain))
		return 0, ""
	}
	c.mu.Unlock()

	resolved, method, err := c.h.routeStreaming(http.MethodGet, u.EscapedPath())
	if err != nil {
		c.refuse(f.n, method, err)
		return 0, ""
	}
	ch := c.newChannel(f.n, resolved.Route, *method, o.credit)

	c.mu.Lock()
	if c.closing { // Shutdown began while the route was resolved.
		c.mu.Unlock()
		c.refuse(f.n, nil, apierr.ShuttingDown(domain, ""))
		return 0, ""
	}
	c.chans[f.n] = ch
	c.disarmIdle()
	c.runners.Add(1)
	c.statuses.Add(1)
	c.mu.Unlock()
	go ch.run(&opening{open: o, url: u, resolved: resolved})
	return 0, ""
}

// refuse sends the status of a channel that never started. method is nil when
// it was refused before its path was routed.
func (c *chanConn) refuse(n uint32, method *route.Method, err error) {
	c.writeStatus(c.ctx, n, statusFrame(c.h.statusOf(method, err), nil))
}

// writeStatus sends a status frame of a channel: the frame of a socket with the
// number of the channel in front, joined in one copy.
func (c *chanConn) writeStatus(ctx context.Context, n uint32, frame []byte) {
	var buf [32]byte
	if err := c.conn.SendParts(ctx, ws.OpText, appendChannelHead(buf[:0], n), frame[1:]); err != nil {
		c.h.options.Logger.Debug("channel status not sent", "channel", n, "error", err)
	}
}
