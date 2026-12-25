package transcode_test

// websocket_handshake_test.go checks everything that happens before the 101
// (protocol 6.4.2 to 6.4.4, 6.4.11).

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
)

// echo is a handler that does nothing and returns OK.
var echo = funcs{
	stream: func(*transcode.Call, *transcode.Stream) error { return nil },
	duplex: func(*transcode.Call, *transcode.Duplex) error { return nil },
}

func TestUpgradeIsMatchedByPathWithTheMethodIgnored(t *testing.T) {
	srv := newServer(t, full{echo})
	// The binding of Chat is PATCH, and an upgrade request is a GET.
	c := srv.open(t, "/v1/chat/r1")
	c.end()
	if got := c.finish(); got.code != 1000 {
		t.Fatalf("close %d", got.code)
	}
}

func TestPlainRequestToAStreamingMethodIsRefused(t *testing.T) {
	srv := newServer(t, full{echo})
	c := srv.dial(t, "GET", "/v1/sink", nil)
	r := c.refused(426)
	if c.resp.Header.Get("Upgrade") != "websocket" || r.Error.Status != "UNIMPLEMENTED" ||
		r.reason() != "UPGRADE_REQUIRED" || r.Error.Message != "This method is served over WebSocket only." ||
		r.Error.Details[0].Metadata["method"] != "t.v1.S.Sink" {
		t.Fatalf("%+v %v", r, c.resp.Header)
	}
}

func TestPlainRequestOverHTTP2IsRefusedWith501AndNoUpgrade(t *testing.T) {
	h := transcode.New(streamTable(), fixtureRegistry(true), full{echo}, "test.example.com")
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/v1/sink", nil)
	req.ProtoMajor, req.Proto = 2, "HTTP/2.0"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 501 || rec.Header().Get("Upgrade") != "" || !strings.Contains(rec.Body.String(), "UPGRADE_REQUIRED") {
		t.Fatalf("%d %v %s", rec.Code, rec.Header(), rec.Body)
	}
}

func TestServerStreamingStillServedOverPlainHTTP(t *testing.T) {
	srv := newServer(t, full{funcs{stream: func(_ *transcode.Call, s *transcode.Stream) error {
		return s.Send([]byte(`{"n":1}`))
	}}})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/watch", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("%v", resp)
	}
}

func TestUpgradeToAUnaryMethodIs400AndAnUnknownPathIs404(t *testing.T) {
	srv := newServer(t, full{echo})
	r := srv.dial(t, "GET", "/v1/plain", handshake()).refused(400)
	if r.reason() != "WEBSOCKET_NOT_SUPPORTED" || r.Error.Message != "This method is not served over WebSocket." {
		t.Fatalf("%+v", r)
	}
	if r := srv.dial(t, "GET", "/v1/nowhere", handshake()).refused(404); r.reason() != "ROUTE_NOT_FOUND" {
		t.Fatalf("%+v", r)
	}
	// A unary method bound to POST only: the failure of 1.5, not a 400.
	if r := srv.dial(t, "GET", "/v1/postonly", handshake()).refused(405); r.reason() != "METHOD_NOT_ALLOWED" {
		t.Fatalf("%+v", r)
	}
}

func TestMalformedHandshakeIs400AndNoOneSends101(t *testing.T) {
	srv := newServer(t, full{echo})
	cases := map[string][]header{
		"no Connection upgrade": append(without(handshake(), "Connection"), header{"Connection", "keep-alive"}),
		"no key":                without(handshake(), "Sec-WebSocket-Key"),
		"an empty key":          append(without(handshake(), "Sec-WebSocket-Key"), header{"Sec-WebSocket-Key", ""}),
		"two keys":              append(handshake(), header{"Sec-WebSocket-Key", "c29tZXRoaW5nIGVsc2U="}),
		"no version":            without(handshake(), "Sec-WebSocket-Version"),
	}
	for name, hs := range cases {
		t.Run(name, func(t *testing.T) {
			r := srv.dial(t, "GET", "/v1/chat/r1", hs).refused(400)
			if r.reason() != "MALFORMED_HANDSHAKE" || r.Error.Message != "The WebSocket handshake is malformed." {
				t.Fatalf("%+v", r)
			}
		})
	}
}

func TestOtherVersionIs426WithTheVersionWeSpeak(t *testing.T) {
	srv := newServer(t, full{echo})
	hs := append(without(handshake(), "Sec-WebSocket-Version"), header{"Sec-WebSocket-Version", "8"})
	c := srv.dial(t, "GET", "/v1/chat/r1", hs)
	r := c.refused(426)
	if r.reason() != "UNSUPPORTED_WEBSOCKET_VERSION" || r.Error.Status != "UNIMPLEMENTED" ||
		c.resp.Header.Get("Sec-WebSocket-Version") != "13" || c.resp.Header.Get("Upgrade") != "websocket" ||
		r.Error.Message != "Only WebSocket version 13 is supported." {
		t.Fatalf("%+v %v", r, c.resp.Header)
	}
}

func TestOrigin(t *testing.T) {
	srv := newServer(t, full{echo}, transcode.WithWebSocket(transcode.WebSocketOptions{
		AllowedOrigins: []string{"https://app.example.com"},
	}))
	host := srv.Listener.Addr().String()
	for origin, ok := range map[string]bool{
		"http://" + host:          true, // The request's own host and port.
		"https://app.example.com": true, // On the allow-list.
		"https://evil.example":    false,
		"http://127.0.0.1:1":      false, // The right host, another port.
		"null":                    false,
	} {
		c := srv.dial(t, "GET", "/v1/chat/r1", handshake(header{"Origin", origin}))
		if ok {
			if c.resp.StatusCode != 101 {
				t.Fatalf("origin %q: %d", origin, c.resp.StatusCode)
			}
			continue
		}
		r := c.refused(403)
		if r.reason() != "ORIGIN_NOT_ALLOWED" || r.Error.Status != "PERMISSION_DENIED" || r.Error.Message != "The origin is not allowed." {
			t.Fatalf("origin %q: %+v", origin, r)
		}
	}
	if c := srv.dial(t, "GET", "/v1/chat/r1", handshake(header{"Origin", "https://evil.example"}, header{"Origin", "https://x"})); c.resp.StatusCode != 403 {
		t.Fatalf("two Origin headers: %d", c.resp.StatusCode)
	}
}

func TestSubprotocolIsTheCodec(t *testing.T) {
	srv := newServer(t, full{echo})
	cases := []struct {
		offered []string
		want    string
	}{
		{nil, ""}, // None offered: JSON, and none answered.
		{[]string{"transcode.v1.json"}, "transcode.v1.json"},
		{[]string{"transcode.v1.proto"}, "transcode.v1.proto"},
		{[]string{"x.other, transcode.v1.proto", "transcode.v1.json"}, "transcode.v1.proto"}, // The first named codec.
		{[]string{"transcode.v1.json", "transcode.v1.proto"}, "transcode.v1.json"},
		{[]string{"transcode.V1.json, transcode.v1.json"}, "transcode.v1.json"}, // Byte for byte.
	}
	for _, tc := range cases {
		var hs []header
		for _, o := range tc.offered {
			hs = append(hs, header{"Sec-WebSocket-Protocol", o})
		}
		c := srv.open(t, "/v1/chat/r1", hs...)
		if got := c.resp.Header.Get("Sec-WebSocket-Protocol"); got != tc.want {
			t.Fatalf("offered %q: answered %q, want %q", tc.offered, got, tc.want)
		}
		if c.resp.Header.Get("Sec-WebSocket-Extensions") != "" {
			t.Fatal("an extension was negotiated")
		}
	}
	for _, offered := range []string{"x.other", "transcode.V1.json", "transcode.v1.bearer.dG9r"} {
		r := srv.dial(t, "GET", "/v1/chat/r1", handshake(header{"Sec-WebSocket-Protocol", offered})).refused(400)
		if r.reason() != "SUBPROTOCOL_NOT_SUPPORTED" || r.Error.Message != "None of the offered subprotocols is supported." {
			t.Fatalf("offered %q: %+v", offered, r)
		}
	}
}

func TestProtoSubprotocolIsNeverChosenWithoutTheCodec(t *testing.T) {
	h := transcode.New(streamTable(), fixtureRegistry(false), full{echo}, "test.example.com")
	srv := httptest.NewServer(h)
	defer srv.Close()
	s := &server{Server: srv, h: h}
	c := s.open(t, "/v1/chat/r1", header{"Sec-WebSocket-Protocol", "transcode.v1.proto, transcode.v1.json"})
	if got := c.resp.Header.Get("Sec-WebSocket-Protocol"); got != "transcode.v1.json" {
		t.Fatalf("answered %q", got)
	}
	if r := s.dial(t, "GET", "/v1/chat/r1", handshake(header{"Sec-WebSocket-Protocol", "transcode.v1.proto"})).refused(400); r.reason() != "SUBPROTOCOL_NOT_SUPPORTED" {
		t.Fatalf("%+v", r)
	}
}

func TestBearerSubprotocolReachesMiddlewareAsAuthorization(t *testing.T) {
	hk := newHooks()
	srv := newServer(t, full{echo}, transcode.Use(hk))
	// base64url, no padding, of "s3cret?>".
	c := srv.open(t, "/v1/chat/r1",
		header{"Sec-WebSocket-Protocol", "transcode.v1.json, transcode.v1.bearer.czNjcmV0Pz4"})
	if got := c.resp.Header.Get("Sec-WebSocket-Protocol"); got != "transcode.v1.json" {
		t.Fatalf("the answer must be the codec alone, got %q", got)
	}
	cx := <-hk.routes
	if got := cx.Request.Header.Get("Authorization"); got != "Bearer s3cret?>" {
		t.Fatalf("Authorization = %q", got)
	}
	if got := cx.Metadata.Text("grpcgateway-authorization"); got != "Bearer s3cret?>" {
		t.Fatalf("metadata = %q", got)
	}
	for name := range cx.Request.Header {
		if strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
			t.Fatalf("%s reached middleware", name)
		}
	}
	for _, key := range cx.Metadata.Keys() {
		if strings.HasPrefix(key, "sec-websocket-") || strings.Contains(key, "grpcgateway-sec-websocket") ||
			key == "upgrade" || key == "connection" {
			t.Fatalf("metadata %q was forwarded", key)
		}
	}
}

func TestAuthorizationHeaderWinsOverTheBearerSubprotocol(t *testing.T) {
	hk := newHooks()
	srv := newServer(t, full{echo}, transcode.Use(hk))
	srv.open(t, "/v1/chat/r1", header{"Authorization", "Bearer real"},
		header{"Sec-WebSocket-Protocol", "transcode.v1.json, transcode.v1.bearer.czNjcmV0"})
	if got := (<-hk.routes).Request.Header.Get("Authorization"); got != "Bearer real" {
		t.Fatalf("Authorization = %q", got)
	}
}

func TestMalformedBearerIs400(t *testing.T) {
	srv := newServer(t, full{echo})
	for name, offered := range map[string]string{
		"padding":       "transcode.v1.json, transcode.v1.bearer.czNjcmV0Pz4=",
		"not base64url": "transcode.v1.json, transcode.v1.bearer.a+b/",
		"empty":         "transcode.v1.json, transcode.v1.bearer.",
		"two of them":   "transcode.v1.json, transcode.v1.bearer.czNj, transcode.v1.bearer.czNj",
		"two in a line": "transcode.v1.json",
	} {
		hs := handshake(header{"Sec-WebSocket-Protocol", offered})
		if name == "two in a line" {
			hs = append(hs, header{"Sec-WebSocket-Protocol", "transcode.v1.bearer.czNj, transcode.v1.bearer.czNj"})
		}
		r := srv.dial(t, "GET", "/v1/chat/r1", hs).refused(400)
		if r.reason() != "MALFORMED_BEARER" || r.Error.Message != "The bearer subprotocol is malformed." {
			t.Fatalf("%s: %+v", name, r)
		}
	}
}

func TestQueryAltAcceptAndContentTypeAreIgnored(t *testing.T) {
	srv := newServer(t, full{echo})
	srv.open(t, "/v1/chat/r1?alt=xml&fields=a", header{"Accept", "text/csv"}, header{"Content-Type", "x/y"})
}

// Chat uses the status table that moves INVALID_ARGUMENT to 422: a binding failure
// follows the override of its method (protocol 5.2).
func TestReservedQueryParameterIsRefusedBeforeThe101(t *testing.T) {
	srv := newServer(t, full{echo})
	if r := srv.dial(t, "GET", "/v1/chat/r1?$x=1", handshake()).refused(422); r.reason() != "UNKNOWN_QUERY_PARAMETER" {
		t.Fatalf("%+v", r)
	}
}

func TestBinderRefusesBeforeThe101WithItsOwnStatus(t *testing.T) {
	srv := newServer(t, full{funcs{
		duplex: echo.duplex,
		bind: func(c *transcode.Call) error {
			return c.RejectUnknownQuery("known")
		},
	}})
	if r := srv.dial(t, "GET", "/v1/chat/r1?typo=1", handshake()).refused(422); r.reason() != "UNKNOWN_QUERY_PARAMETER" {
		t.Fatalf("%+v", r)
	}
	srv.open(t, "/v1/chat/r1?known=1")
}

// reject refuses a call with a status, as an auth interceptor would.
type reject struct{ status int }

func (reject) Name() string { return "reject" }
func (r reject) OnRoute(*middleware.RouteCx) error {
	return transcodeError(r.status)
}

func TestFailuresAreReportedInTheOrderOfTheSpec(t *testing.T) {
	bad := func(hs []header, name string, h ...header) []header { return append(without(hs, name), h...) }
	badHandshake := without(handshake(), "Sec-WebSocket-Key")
	badOrigin := header{"Origin", "https://evil.example"}
	badProtocol := header{"Sec-WebSocket-Protocol", "x.other"}

	cases := []struct {
		name   string
		target string
		hs     []header
		status int
		reason string
	}{
		{"routing before the handshake", "/v1/nowhere", badHandshake, 404, "ROUTE_NOT_FOUND"},
		{"a unary method before the handshake", "/v1/plain", badHandshake, 400, "WEBSOCKET_NOT_SUPPORTED"},
		{"the handshake before the origin", "/v1/chat/r1", append(badHandshake, badOrigin), 400, "MALFORMED_HANDSHAKE"},
		{"the version after the other headers", "/v1/chat/r1", bad(badHandshake, "Sec-WebSocket-Version", header{"Sec-WebSocket-Version", "8"}), 400, "MALFORMED_HANDSHAKE"},
		{"the origin before the subprotocol", "/v1/chat/r1", append(handshake(), badOrigin, badProtocol), 403, "ORIGIN_NOT_ALLOWED"},
		{"the subprotocol before binding", "/v1/chat/r1?$x=1", append(handshake(), badProtocol), 400, "SUBPROTOCOL_NOT_SUPPORTED"},
		{"binding before middleware", "/v1/chat/r1?$x=1", handshake(), 422, "UNKNOWN_QUERY_PARAMETER"},
	}
	srv := newServer(t, full{echo}, transcode.Use(reject{401}))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := srv.dial(t, "GET", tc.target, tc.hs).refused(tc.status)
			if r.reason() != tc.reason {
				t.Fatalf("reason %q, want %q", r.reason(), tc.reason)
			}
		})
	}

	// Middleware before the dispatcher: the 401 wins over the UNIMPLEMENTED of a
	// dispatcher that cannot receive a stream.
	h := transcode.New(streamTable(), fixtureRegistry(true), streamOnly{full{echo}}, "test.example.com", transcode.Use(reject{401}))
	s := httptest.NewServer(h)
	defer s.Close()
	if c := (&server{Server: s, h: h}).dial(t, "GET", "/v1/chat/r1", handshake()); c.resp.StatusCode != 401 {
		t.Fatalf("status %d, want 401", c.resp.StatusCode)
	}
}

func TestDispatcherThatCannotReceiveAStreamIsUnimplemented(t *testing.T) {
	h := transcode.New(streamTable(), fixtureRegistry(true), streamOnly{full{echo}}, "test.example.com")
	s := httptest.NewServer(h)
	defer s.Close()
	srv := &server{Server: s, h: h}
	if r := srv.dial(t, "GET", "/v1/chat/r1", handshake()).refused(501); r.Error.Status != "UNIMPLEMENTED" {
		t.Fatalf("%+v", r)
	}
	srv.open(t, "/v1/watch") // A server-streaming method needs StreamDispatcher only.
}

func TestResponseWriterThatCannotBeHijackedIs501(t *testing.T) {
	h := transcode.New(streamTable(), fixtureRegistry(true), full{echo}, "test.example.com")
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/v1/chat/r1", nil)
	for _, hd := range handshake() {
		req.Header.Set(hd[0], hd[1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 501 || rec.Header().Get("Sec-WebSocket-Accept") != "" || !strings.Contains(rec.Body.String(), "WEBSOCKET_UNAVAILABLE") {
		t.Fatalf("%d %v", rec.Code, rec.Header())
	}
}
