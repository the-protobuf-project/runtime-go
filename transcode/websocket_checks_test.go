package transcode

// websocket_checks_test.go pins the pre-101 checks that need no connection.

import (
	"net/http"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

func TestOwnOriginIsComparedUnderTheOriginsScheme(t *testing.T) {
	// The gateway sees plain HTTP behind a proxy that ends TLS, so the default
	// port must come from the origin and not from this connection.
	for _, c := range []struct {
		origin, host string
		want         bool
	}{
		{"https://api.example.com", "api.example.com", true},
		{"https://api.example.com", "api.example.com:443", true},
		{"https://api.example.com:443", "api.example.com", true},
		{"http://api.example.com", "API.example.com:80", true},
		{"https://api.example.com", "api.example.com:8443", false},
		{"https://api.example.com:8443", "api.example.com", false},
		{"https://evil.example", "api.example.com", false},
		{"ftp://api.example.com", "api.example.com", false},
		{"null", "api.example.com", false},
	} {
		h := &Handler{}
		if got := h.originAllowed(c.origin, &http.Request{Host: c.host}); got != c.want {
			t.Errorf("origin %s, host %s: %v, want %v", c.origin, c.host, got, c.want)
		}
	}
}

func TestABearerTokenThatCannotBeAHeaderIsRefused(t *testing.T) {
	for token, want := range map[string]bool{
		"s3cret?>": true, "a\tb": true, "a\r\nX-Admin: 1": false, "a\x00b": false, "a\x7f": false,
	} {
		if got := headerValue([]byte(token)); got != want {
			t.Errorf("%q: %v, want %v", token, got, want)
		}
	}
}

func TestA426NamesTheUpgradeInConnection(t *testing.T) {
	for name, err := range map[string]*apierr.Error{
		"required": apierr.UpgradeRequired(false, "d", "m"),
		"version":  apierr.UnsupportedWebSocketVersion("d", "m"),
	} {
		h := err.Headers()
		if err.HTTP != 426 || h.Get("Upgrade") != "websocket" || h.Get("Connection") != "Upgrade" {
			t.Errorf("%s: %d %v", name, err.HTTP, h)
		}
	}
	if h := apierr.UpgradeRequired(true, "d", "m").Headers(); h.Get("Upgrade") != "" || h.Get("Connection") != "" {
		t.Errorf("over HTTP/2: %v, want neither header", h)
	}
}
