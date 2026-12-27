package core

import (
	"errors"
	"testing"
)

func TestHandshakeOpens(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	if !p.ra.has(EventOpen) || !p.rb.has(EventOpen) {
		t.Fatalf("no OPEN event: %v %v", p.ra.log, p.rb.log)
	}
	if got := p.a.Peer().AgreedNames; got != 3 {
		t.Fatalf("agreed names %d", got)
	}
	if p.a.Counter(SessionsOpened) != 1 || p.b.Counter(SessionsOpened) != 1 {
		t.Fatal("sessions opened")
	}
	if p.a.Peer().TxCodec != 1 || p.a.Peer().RxCodec != 1 {
		t.Fatalf("codecs %+v", p.a.Peer())
	}
}

func TestPing(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.must(p.a.Ping(p.now))
	if err := p.a.Ping(p.now); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("second ping: %v", err)
	}
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusOK {
		t.Fatalf("ping result: %v", p.ra.log)
	}
}

func TestCloseLosesPeer(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.must(p.a.Close(0, p.now))
	if p.a.State() != StateClosed {
		t.Fatal("a not closed")
	}
	p.pump()
	if p.b.State() != StateHello || !p.rb.has(EventLost) {
		t.Fatalf("b: %v %v", p.b.State(), p.rb.log)
	}
}

func TestTransportDown(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.must(p.a.TransportDown(p.now))
	if p.a.State() != StateClosed || p.a.Counter(SessionsLost) != 1 {
		t.Fatal("down")
	}
}

func TestSetupTimeout(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.drop = func(from byte, u []byte) bool { return u[0]>>4 == 1 } // no DATA gets through
	p.must(p.a.TransportUp(0x1111, p.now))
	p.must(p.b.TransportUp(0x2222, p.now))
	p.pump()
	if p.a.State() != StateEstablished {
		t.Fatalf("state %v", p.a.State())
	}
	p.now += 10000
	p.must(p.a.Tick(p.now))
	if p.a.State() != StateHello || !p.ra.has(EventLost) {
		t.Fatalf("after timeout: %v %v", p.a.State(), p.ra.log)
	}
}

func TestCRCBinding(t *testing.T) {
	f := defaultFacts()
	f.Integrity, f.Ordered, f.Reliable = false, false, false
	p := newPair(t, defaultConfig(), f)
	p.open()
}

func TestStreamBinding(t *testing.T) {
	f := defaultFacts()
	f.Boundaries = false
	p := newPair(t, defaultConfig(), f)
	p.open()
}
