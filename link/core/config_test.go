package core

import (
	"errors"
	"testing"
)

func TestNewRefusesBadSettings(t *testing.T) {
	nonce := func() uint32 { return 1 }
	mut := []func(*Config, *Facts){
		func(c *Config, _ *Facts) { c.MaxPacket = 19 },
		func(c *Config, _ *Facts) { c.MaxMessage = 70000 },
		func(c *Config, _ *Facts) { c.Channels = 17 },
		func(c *Config, _ *Facts) { c.TxSlots = 256 },
		func(c *Config, _ *Facts) { c.Retries = 256 },
		func(c *Config, _ *Facts) { c.NamesDigests = []uint32{0} },
		func(c *Config, _ *Facts) { c.Codecs = nil },
		func(c *Config, _ *Facts) { c.StreamWindow = 16 },
		func(_ *Config, f *Facts) { f.MTU = 19 },
		func(_ *Config, f *Facts) { f.Integrity = false; f.MTU = 23 },
	}
	for i, m := range mut {
		cfg, facts := defaultConfig(), defaultFacts()
		m(&cfg, &facts)
		if _, err := New(cfg, facts, nonce, &rec{}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("setting %d: %v", i, err)
		}
	}
	if _, err := New(Config{Codecs: []uint8{1}}, defaultFacts(), nonce, &rec{}); err != nil {
		t.Fatalf("zero Config with a codec: %v", err)
	}
}

func TestSetMTUBelowKeptPacketLosesSession(t *testing.T) {
	p := newPair(t, bigConfig(), smallFacts())
	p.open()
	p.must(p.a.Publish(1, 32, true, make([]byte, 500), p.now))
	buf := make([]byte, 100)
	if n, _ := p.a.PollSend(buf, p.now); n == 0 {
		t.Fatal("no packet")
	}
	if err := p.a.SetMTU(10, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("mtu 10: %v", err)
	}
	p.must(p.a.SetMTU(30, p.now))
	if p.a.State() != StateHello || !p.ra.has(EventLost) || p.ra.events[len(p.ra.events)-1].Arg != int32(LostMTU) {
		t.Fatalf("a: %v %v", p.a.State(), p.ra.log)
	}
}

func TestNonceRules(t *testing.T) {
	if got := distinctNonce(0, 5, 6); got != 7 {
		t.Fatalf("0 -> %d", got)
	}
	if got := distinctNonce(5, 5, 6); got != 7 {
		t.Fatalf("previous -> %d", got)
	}
	if got := distinctNonce(0xFFFFFFFF, 0xFFFFFFFF, 0); got != 1 {
		t.Fatalf("wrap -> %d", got)
	}
	p := newPair(t, defaultConfig(), defaultFacts())
	if err := p.a.TransportUp(0, 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("nonce 0: %v", err)
	}
}

func TestCountersAndNextDeadline(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	if p.a.NextDeadline() != NoDeadline {
		t.Fatal("a closed link has no deadline")
	}
	p.must(p.a.TransportUp(0x1111, 0))
	buf := make([]byte, p.a.WireUnitSize())
	if n, _ := p.a.PollSend(buf, 0); n != 18 {
		t.Fatalf("HELLO of %d bytes", n)
	}
	if p.a.NextDeadline() != 500 {
		t.Fatalf("deadline %d", p.a.NextDeadline())
	}
	if p.a.Counter(PacketsOut) != 1 || p.a.Counters().Get(PacketsOut) != 1 {
		t.Fatal("PACKETS_OUT")
	}
	if _, err := p.a.PollSend(buf[:5], 0); !errors.Is(err, ErrBufferTooSmall) {
		t.Fatalf("small buffer: %v", err)
	}
}
