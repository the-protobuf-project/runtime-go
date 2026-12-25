package transcode_test

// websocket_h2_test.go checks HTTP/2: the gateway must not advertise
// SETTINGS_ENABLE_CONNECT_PROTOCOL, and a plain request to a method served over
// WebSocket only is a 501 there (protocol 6.4.1, 6.4.2).

import (
	"crypto/tls"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

// h2Server is a TLS server that speaks HTTP/2.
func h2Server(t *testing.T) *httptest.Server {
	t.Helper()
	h := transcode.New(streamTable(), fixtureRegistry(true), full{echo}, "test.example.com")
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func TestSettingsDoNotEnableTheConnectProtocol(t *testing.T) {
	srv := h2Server(t)
	dialer := tls.Dialer{Config: &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2"}}}
	raw, err := dialer.DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	nc := raw.(*tls.Conn)
	if nc.ConnectionState().NegotiatedProtocol != "h2" {
		t.Fatal("HTTP/2 was not negotiated")
	}
	_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
	// The preface, and an empty SETTINGS of ours.
	if _, err := nc.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")); err != nil {
		t.Fatal(err)
	}
	for {
		var head [9]byte
		if _, err := io.ReadFull(nc, head[:]); err != nil {
			t.Fatalf("no SETTINGS frame from the server: %v", err)
		}
		length := int(head[0])<<16 | int(head[1])<<8 | int(head[2])
		payload := make([]byte, length)
		if _, err := io.ReadFull(nc, payload); err != nil {
			t.Fatal(err)
		}
		if head[3] != 4 || head[4]&1 != 0 { // Not SETTINGS, or the acknowledgement.
			continue
		}
		for i := 0; i+6 <= len(payload); i += 6 {
			if id := binary.BigEndian.Uint16(payload[i:]); id == 8 {
				t.Fatal("the server advertises SETTINGS_ENABLE_CONNECT_PROTOCOL")
			}
		}
		return
	}
}

func TestPlainRequestToAStreamingMethodOverRealHTTP2Is501(t *testing.T) {
	srv := h2Server(t)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/sink", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.ProtoMajor != 2 || resp.StatusCode != 501 || resp.Header.Get("Upgrade") != "" {
		t.Fatalf("%s %d %v %s", resp.Proto, resp.StatusCode, resp.Header, body)
	}
	if !strings.Contains(string(body), "UPGRADE_REQUIRED") {
		t.Fatalf("%s", body)
	}
}
