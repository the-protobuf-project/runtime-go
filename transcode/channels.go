package transcode

// channels.go is the upgrade of a connection of channels (protocol 6.5.1): the
// handshake, the Origin and the subprotocol of 6.4.3 steps 2 to 4, and no
// routing and no middleware, which run per channel.

import (
	"errors"
	"net/http"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// serveChannelPath serves a request to the path of the channel endpoint: an
// upgrade request opens a connection, and any other, whatever its method, is
// refused with 426 as a method that is served over WebSocket only is (6.4.2).
func (h *Handler) serveChannelPath(w http.ResponseWriter, r *http.Request) {
	if !ws.IsUpgrade(r.Header) {
		h.renderError(w, apierr.UpgradeRequired(r.ProtoMajor >= 2, h.domain, ""))
		return
	}
	key, err := h.checkHandshake(r, "")
	if err == nil {
		err = h.checkOrigin(r, "")
	}
	var up upgrade
	if err == nil {
		up, err = h.chooseChannelProtocol(r)
	}
	if err != nil {
		h.renderError(w, err)
		return
	}
	up.key = key
	h.serveChannels(w, r, up)
}

// chooseChannelProtocol is step 4 for a connection of channels: the subprotocol
// must be offered, and a bearer token may come with it.
func (h *Handler) chooseChannelProtocol(r *http.Request) (upgrade, error) {
	offered := ws.Tokens(r.Header, "Sec-WebSocket-Protocol")
	var up upgrade
	for _, token := range offered {
		if token == protocolChannels {
			up.protocol, up.entry = token, h.codecs.ByName("json")
			break
		}
	}
	if up.protocol == "" {
		return up, apierr.SubprotocolNotSupported(h.domain, "")
	}
	if err := h.needCodec(up.entry, ""); err != nil {
		return up, err
	}
	var err error
	up.bearer, err = h.bearerOf(offered, "")
	return up, err
}

// serveChannels upgrades the request and serves the connection until it ends.
func (h *Handler) serveChannels(w http.ResponseWriter, r *http.Request, up upgrade) {
	if h.sockets.closed() {
		h.renderError(w, apierr.ShuttingDown(h.domain, "").WithHTTP(http.StatusServiceUnavailable))
		return
	}
	config := h.socketConfig()
	config.Shared = true
	c := h.newChanConn(r, up, config)
	config.OnIdle = c.onIdle
	nc, br, err := ws.Upgrade(w, up.key, up.protocol, config.WriteTimeout)
	if err != nil {
		if errors.Is(err, ws.ErrNotHijackable) {
			h.renderError(w, apierr.UpgradeUnavailable(h.domain, ""))
			return
		}
		h.options.Logger.Debug("websocket handshake not written", "error", err)
		return
	}
	c.conn = ws.New(nc, br, config)
	if !h.sockets.add(c) {
		go c.shutdown()
	}
	defer h.sockets.remove(c)
	c.run()
}

// isChannelPath reports whether a request path is the channel endpoint, which is
// compared exactly (protocol 6.5.1).
func (h *Handler) isChannelPath(path string) bool {
	endpoint := h.table.Channels()
	return endpoint != "" && path == endpoint
}
