package mqtt_test

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// First bytes of the control packets that the stub looks for.
const (
	pktConnect    = 0x10
	pktPuback     = 0x40
	pktSubscribe  = 0x82
	pktDisconnect = 0xE0
)

// packet is one MQTT control packet that a client sent: its first byte and its body.
type packet struct {
	first byte
	body  []byte
}

// reason is the reason code of a DISCONNECT: 0x00 when the packet has no body.
func (p packet) reason() byte {
	if len(p.body) == 0 {
		return 0
	}
	return p.body[0]
}

// readPacket reads one whole control packet: the first byte, the remaining
// length (1 to 4 bytes) and the body, however TCP cut them into reads.
func readPacket(r *bufio.Reader) (packet, error) {
	first, err := r.ReadByte()
	if err != nil {
		return packet{}, err
	}
	n, shift := 0, 0
	for i := 0; i < 4; i++ {
		b, berr := r.ReadByte()
		if berr != nil {
			return packet{}, berr
		}
		n |= int(b&0x7F) << shift
		shift += 7
		if b&0x80 == 0 {
			break
		}
	}
	body := make([]byte, n)
	_, err = io.ReadFull(r, body)
	return packet{first, body}, err
}

// connack builds a CONNACK of success with the given properties.
func connack(props ...byte) []byte {
	return append([]byte{0x20, byte(3 + len(props)), 0x00, 0x00, byte(len(props))}, props...)
}

// suback answers a SUBSCRIBE with QoS 1 granted for each of its filters.
func suback(sub packet) []byte {
	pos := 3 + int(sub.body[2]) // packet id, properties length, properties
	out := []byte{0x90, 0, sub.body[0], sub.body[1], 0x00}
	for pos < len(sub.body) {
		pos += 2 + int(binary.BigEndian.Uint16(sub.body[pos:])) + 1
		out = append(out, 0x01)
	}
	out[1] = byte(len(out) - 2)
	return out
}

// stub is a broker of one test that answers CONNECT with a CONNACK that the test
// chose and every SUBSCRIBE with a grant, and keeps every packet a client sent.
type stub struct {
	url  string
	mu   sync.Mutex
	seen []packet
	conn net.Conn
}

// startStub listens on 127.0.0.1 and serves every connection until the test ends.
func startStub(t *testing.T, ack []byte) *stub {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(bg, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stub{url: "tcp://" + ln.Addr().String()}
	t.Cleanup(func() {
		_ = ln.Close()
		s.mu.Lock()
		if s.conn != nil {
			_ = s.conn.Close()
		}
		s.mu.Unlock()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conn = c
			s.mu.Unlock()
			go s.serve(c, ack)
		}
	}()
	return s
}

func (s *stub) serve(c net.Conn, ack []byte) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		p, err := readPacket(r)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.seen = append(s.seen, p)
		s.mu.Unlock()
		switch p.first {
		case pktConnect:
			_, _ = c.Write(ack)
		case pktSubscribe:
			_, _ = c.Write(suback(p))
		}
	}
}

// send writes bytes to the newest connection.
func (s *stub) send(t *testing.T, b []byte) {
	t.Helper()
	s.mu.Lock()
	c := s.conn
	s.mu.Unlock()
	if _, err := c.Write(b); err != nil {
		t.Fatal(err)
	}
}

// find returns the first packet of the given first byte that a client sent.
func (s *stub) find(first byte) (packet, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.seen {
		if p.first == first {
			return p, true
		}
	}
	return packet{}, false
}

// wait returns the first packet of the given first byte, a PINGREQ or any other
// packet before it skipped, or fails after five seconds.
func (s *stub) wait(t *testing.T, first byte) packet {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if p, ok := s.find(first); ok {
			return p
		}
	}
	t.Fatalf("no packet of first byte %#02x", first)
	return packet{}
}
