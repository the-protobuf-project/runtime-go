package transcode_test

// channels_basic_test.go checks the endpoint and its upgrade (protocol 6.5.1).

import (
	"encoding/base64"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

func TestAChannelServesAServerStreamingCall(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(c *transcode.Call, s *transcode.Stream) error {
		s.SetTrailer("X-Request-Id", "r-1")
		return s.Send([]byte(`{"n":1}`))
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	c.expect(`{"channel":1,"message":{"n":1}}`)
	c.expect(`{"channel":1,"status":{"code":0,"name":"OK"},"trailers":{"x-request-id":"r-1"}}`)
}

func TestAPlainRequestToTheEndpointIs426WhateverItsMethod(t *testing.T) {
	srv := newChannelServer(t, full{}, quiet)
	for _, method := range []string{"GET", "POST", "PUT", "DELETE"} {
		c := srv.dial(t, method, channelPath, nil)
		r := c.refused(426)
		if r.reason() != "UPGRADE_REQUIRED" || r.Error.Status != "UNIMPLEMENTED" ||
			c.resp.Header.Get("Upgrade") != "websocket" || c.resp.Header.Get("Connection") != "Upgrade" {
			t.Errorf("%s: %+v %v", method, r, c.resp.Header)
		}
	}
}

func TestTheEndpointIsOffUnlessTheTableNamesIt(t *testing.T) {
	srv := newServer(t, full{}, transcode.WithWebSocket(quiet))
	c := srv.dial(t, "GET", channelPath, handshake(header{"Sec-WebSocket-Protocol", channelProtocol}))
	c.refused(404)
}

func TestTheSubprotocolOfChannelsMustBeOffered(t *testing.T) {
	srv := newChannelServer(t, full{}, quiet)
	for name, offered := range map[string][]header{
		"none offered":     nil,
		"the 6.4 json one": {{"Sec-WebSocket-Protocol", "transcode.v1.json"}},
		"the proto one":    {{"Sec-WebSocket-Protocol", "transcode.v1.proto"}},
		"a bearer alone":   {{"Sec-WebSocket-Protocol", "transcode.v1.bearer.dG9r"}},
		"something else":   {{"Sec-WebSocket-Protocol", "chat"}},
	} {
		c := srv.dial(t, "GET", channelPath, append(handshake(), offered...))
		if r := c.refused(400); r.reason() != "SUBPROTOCOL_NOT_SUPPORTED" || r.Error.Status != "INVALID_ARGUMENT" {
			t.Errorf("%s: %+v", name, r)
		}
	}
}

func TestOnlyTheChannelsSubprotocolIsAnswered(t *testing.T) {
	srv := newChannelServer(t, full{}, quiet)
	c := srv.dial(t, "GET", channelPath, handshake(
		header{"Sec-WebSocket-Protocol", "transcode.v1.json, " + channelProtocol + ", transcode.v1.bearer.dG9r"}))
	if c.resp.StatusCode != 101 || c.resp.Header.Get("Sec-WebSocket-Protocol") != channelProtocol ||
		c.resp.Header.Get("Sec-WebSocket-Extensions") != "" {
		t.Fatalf("%d %v", c.resp.StatusCode, c.resp.Header)
	}
}

func TestTheBearerSubprotocolReachesMiddlewareOncePerChannel(t *testing.T) {
	rec := newRecorder()
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet,
		transcode.Use(rec))
	token := base64.RawURLEncoding.EncodeToString([]byte("s3cret"))
	c := srv.channels(t, header{"Sec-WebSocket-Protocol", "transcode.v1.bearer." + token})
	if len(rec.seen()) != 0 {
		t.Fatal("middleware ran at the upgrade")
	}
	c.open(1, "/v1/watch")
	c.ok(1)
	c.open(2, "/v1/watch")
	c.ok(2)
	for _, h := range rec.seen() {
		if h.Get("Authorization") != "Bearer s3cret" || h.Get("Sec-WebSocket-Protocol") != "" {
			t.Errorf("middleware saw %v", h)
		}
	}
	if len(rec.seen()) != 2 {
		t.Errorf("middleware ran %d times for 2 channels", len(rec.seen()))
	}
}

func TestTheUpgradeIsRefusedLikeThatOfASocket(t *testing.T) {
	srv := newChannelServer(t, full{}, quiet, transcode.WithWebSocket(transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1}))
	proto := header{"Sec-WebSocket-Protocol", channelProtocol}
	for name, c := range map[string]struct {
		hs     []header
		status int
		reason string
	}{
		"origin":    {append(handshake(proto), header{"Origin", "https://evil.example"}), 403, "ORIGIN_NOT_ALLOWED"},
		"no key":    {append(without(handshake(), "Sec-WebSocket-Key"), proto), 400, "MALFORMED_HANDSHAKE"},
		"version":   {append(without(handshake(), "Sec-WebSocket-Version"), proto, header{"Sec-WebSocket-Version", "12"}), 426, "UNSUPPORTED_WEBSOCKET_VERSION"},
		"bad token": {append(handshake(proto), header{"Sec-WebSocket-Protocol", "transcode.v1.bearer.!!"}), 400, "MALFORMED_BEARER"},
	} {
		got := srv.dial(t, "GET", channelPath, c.hs)
		if r := got.refused(c.status); r.reason() != c.reason {
			t.Errorf("%s: %+v", name, r)
		}
	}
}
