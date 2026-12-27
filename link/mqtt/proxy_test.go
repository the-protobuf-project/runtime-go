package mqtt_test

import (
	"net"
	"sync"
	"testing"
)

// proxy is a TCP relay on 127.0.0.1 between a client and the broker: a test
// cuts the leg with Cut, and reads the bytes of each direction with tap.
type proxy struct {
	ln     net.Listener
	target string
	tap    func(conn int, toBroker bool, data []byte)

	mu    sync.Mutex
	conns []net.Conn
	count int // connections made through the relay so far
}

// newProxy relays to target (host:port); tap may be nil.
func newProxy(t *testing.T, target string, tap func(conn int, toBroker bool, data []byte)) *proxy {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(bg, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, target: target, tap: tap}
	go p.accept()
	t.Cleanup(func() { _ = ln.Close(); p.Cut() })
	return p
}

// URL is the address of the relay for WithBroker.
func (p *proxy) URL() string { return "tcp://" + p.ln.Addr().String() }

func (p *proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		var d net.Dialer
		s, err := d.DialContext(bg, "tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, s)
		p.count++
		n := p.count
		p.mu.Unlock()
		go p.pipe(s, c, n, true)
		go p.pipe(c, s, n, false)
	}
}

func (p *proxy) pipe(dst, src net.Conn, conn int, toBroker bool) {
	buf := make([]byte, 64*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if p.tap != nil {
				p.tap(conn, toBroker, append([]byte(nil), buf[:n]...))
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				err = werr
			}
		}
		if err != nil {
			_ = dst.Close()
			_ = src.Close()
			return
		}
	}
}

// Cut closes every connection that goes through the relay now; the relay keeps listening.
func (p *proxy) Cut() {
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// dialTCP opens a connection to a broker for a client of the test.
func dialTCP(addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(bg, "tcp", addr)
}
