package ws_test

// helpers_test.go is a minimal client: it writes masked frames the way a
// browser would, and reads the server's.

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// peer is the client end of a connection.
type peer struct {
	t  *testing.T
	nc net.Conn
	br *bufio.Reader
}

// pipe returns a server connection over an in-memory pipe, and its client end.
// net.Pipe has no buffer, so a write blocks until the other side reads it.
func pipe(t *testing.T, cfg ws.Config) (*ws.Conn, *peer) {
	t.Helper()
	server, client := net.Pipe()
	c := ws.New(server, bufio.NewReader(server), cfg)
	t.Cleanup(func() { c.Drop(); _ = client.Close() })
	return c, &peer{t: t, nc: client, br: bufio.NewReader(client)}
}

// raw writes bytes as they are.
func (p *peer) raw(b []byte) {
	_ = p.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = p.nc.Write(b) // A failure shows as the read that never completes.
}

// frameBytes encodes one client frame. A zero rsv and a correct mask make it
// valid; the tests break one thing at a time.
func frameBytes(fin bool, rsv byte, op byte, masked bool, payload []byte) []byte {
	b0 := op | rsv
	if fin {
		b0 |= 0x80
	}
	out := []byte{b0}
	var m byte
	if masked {
		m = 0x80
	}
	switch n := len(payload); {
	case n < 126:
		out = append(out, m|byte(n))
	case n < 1<<16:
		out = append(out, m|126, byte(n>>8), byte(n))
	default:
		out = binary.BigEndian.AppendUint64(append(out, m|127), uint64(n))
	}
	if !masked {
		return append(out, payload...)
	}
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	out = append(out, key[:]...)
	for i, c := range payload {
		out = append(out, c^key[i&3])
	}
	return out
}

// send writes one valid masked frame.
func (p *peer) send(fin bool, op ws.Opcode, payload string) {
	p.raw(frameBytes(fin, 0, byte(op), true, []byte(payload)))
}

// read reads one server frame.
func (p *peer) read() (ws.Opcode, []byte) {
	p.t.Helper()
	_ = p.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var h [2]byte
	if _, err := io.ReadFull(p.br, h[:]); err != nil {
		p.t.Fatalf("read frame: %v", err)
	}
	if h[0]&0x80 == 0 || h[0]&0x70 != 0 || h[1]&0x80 != 0 {
		p.t.Fatalf("bad server frame header % x", h)
	}
	n := int(h[1] & 0x7f)
	switch n {
	case 126:
		var l [2]byte
		_, _ = io.ReadFull(p.br, l[:])
		n = int(binary.BigEndian.Uint16(l[:]))
	case 127:
		var l [8]byte
		_, _ = io.ReadFull(p.br, l[:])
		n = int(binary.BigEndian.Uint64(l[:]))
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(p.br, payload); err != nil {
		p.t.Fatalf("read payload: %v", err)
	}
	return ws.Opcode(h[0] & 0x0f), payload
}

// expectClose reads a frame and checks it is a Close with the code.
func (p *peer) expectClose(code int) {
	p.t.Helper()
	op, payload := p.read()
	if op != ws.OpClose || len(payload) < 2 {
		p.t.Fatalf("got opcode %d payload %q, want Close %d", op, payload, code)
	}
	if got := int(binary.BigEndian.Uint16(payload)); got != code {
		p.t.Fatalf("close code %d, want %d", got, code)
	}
}

// closeBody is the code of a Close.
func closeBody(code int) string {
	return string(binary.BigEndian.AppendUint16(nil, uint16(code)))
}

// waitDead waits for the reading side to end.
func waitDead(t *testing.T, c *ws.Conn) {
	t.Helper()
	select {
	case <-c.Dead():
	case <-time.After(5 * time.Second):
		t.Fatal("the reading side did not end")
	}
}
