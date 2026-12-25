package ws

// handshake.go is the opening handshake of RFC 6455 4.2.2: checking what a
// request offers and answering it with 101.

import (
	"bufio"
	"crypto/sha1" //nolint:gosec // RFC 6455 4.2.2 fixes SHA-1 for the accept key; it is not a security use.
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
)

// guid is the GUID of RFC 6455 1.3, appended to the key before hashing.
const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// AcceptKey is the Sec-WebSocket-Accept value for a Sec-WebSocket-Key.
func AcceptKey(key string) string {
	sum := sha1.Sum([]byte(key + guid)) //nolint:gosec // See the import.
	return base64.StdEncoding.EncodeToString(sum[:])
}

// Tokens returns the comma-separated tokens of every line of a header, with the
// whitespace around each removed and empty ones dropped.
//
// A header may be sent as several lines, and a client may split a list across
// them, so every line counts (RFC 9110 5.3).
func Tokens(h http.Header, name string) []string {
	var out []string
	for _, line := range h.Values(name) {
		for _, token := range strings.Split(line, ",") {
			if token = strings.Trim(token, " \t"); token != "" {
				out = append(out, token)
			}
		}
	}
	return out
}

// HasToken reports whether a header lists a token, ignoring case.
func HasToken(h http.Header, name, token string) bool {
	for _, have := range Tokens(h, name) {
		if strings.EqualFold(have, token) {
			return true
		}
	}
	return false
}

// IsUpgrade reports whether a request asks to upgrade to a WebSocket.
func IsUpgrade(h http.Header) bool { return HasToken(h, "Upgrade", "websocket") }

// Upgrade takes the connection from the response writer and answers 101.
//
// The response names no extension, whatever the request offered, and echoes
// protocol (when not empty) as the one Sec-WebSocket-Protocol. The returned
// reader holds any bytes the client sent after its request, so the first frame
// is not lost if it was pipelined behind the handshake.
//
// A writer that cannot be hijacked gives [ErrNotHijackable] with nothing
// written; any other error leaves the connection closed.
func Upgrade(w http.ResponseWriter, key, protocol string, writeTimeout time.Duration) (net.Conn, *bufio.Reader, error) {
	nc, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, nil, errors.Join(ErrNotHijackable, err)
	}
	// The server may have set deadlines for the request it read; they now
	// belong to this connection and would cut it short.
	_ = nc.SetDeadline(time.Time{})

	var b strings.Builder
	b.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ")
	b.WriteString(AcceptKey(key))
	b.WriteString("\r\n")
	if protocol != "" {
		b.WriteString("Sec-WebSocket-Protocol: " + protocol + "\r\n")
	}
	b.WriteString("\r\n")

	if writeTimeout > 0 {
		_ = nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	}
	if _, err := nc.Write([]byte(b.String())); err != nil {
		_ = nc.Close()
		return nil, nil, err
	}
	_ = nc.SetWriteDeadline(time.Time{})
	return nc, rw.Reader, nil
}
