package core

import (
	"bytes"
	"errors"
	"testing"
)

func bigConfig() Config {
	c := defaultConfig()
	c.MaxMessage = 4096
	return c
}

func smallFacts() Facts {
	f := defaultFacts()
	f.MTU = 40
	return f
}

func TestPublishBestEffort(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.must(p.a.Publish(1, 32, false, []byte("hello"), p.now))
	p.pump()
	if len(p.rb.messages) != 1 || string(p.rb.messages[0].Payload) != "hello" || p.rb.messages[0].Acknowledged {
		t.Fatalf("messages: %+v", p.rb.messages)
	}
	if len(p.ra.results) != 0 {
		t.Fatal("a best-effort publish reports nothing")
	}
}

func TestPublishAcknowledgedFragmented(t *testing.T) {
	p := newPair(t, bigConfig(), smallFacts())
	p.open()
	payload := bytes.Repeat([]byte("0123456789"), 300)
	p.must(p.a.Publish(2, 33, true, payload, p.now))
	p.pump()
	if len(p.rb.messages) != 1 || !bytes.Equal(p.rb.messages[0].Payload, payload) {
		t.Fatalf("not delivered: %d", len(p.rb.messages))
	}
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusOK || p.ra.results[0].CallID != 0 {
		t.Fatalf("results: %v", p.ra.log)
	}
}

func TestPublishBestEffortFragmented(t *testing.T) {
	p := newPair(t, bigConfig(), smallFacts())
	p.open()
	payload := bytes.Repeat([]byte("abcdefghij"), 100)
	p.must(p.a.Publish(1, 32, false, payload, p.now))
	p.pump()
	if len(p.rb.messages) != 1 || !bytes.Equal(p.rb.messages[0].Payload, payload) {
		t.Fatal("not delivered")
	}
}

func TestPublishResults(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	if err := p.a.Publish(1, 32, false, nil, 0); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("closed: %v", err)
	}
	p.open()
	cases := []struct {
		ch, id int
		pl     []byte
		want   error
	}{
		{0, 32, nil, ErrInvalidArgument}, {4, 32, nil, ErrInvalidArgument}, {1, 31, nil, ErrUnknownID},
		{1, 35, nil, ErrUnknownID}, {1, 32, make([]byte, 1025), ErrTooLarge}, {1, 32, []byte{1}, nil},
	}
	for _, c := range cases {
		if err := p.a.Publish(c.ch, c.id, false, c.pl, p.now); !errors.Is(err, c.want) {
			t.Errorf("publish %d/%d: %v, want %v", c.ch, c.id, err, c.want)
		}
	}
}

func TestPublishHandlerAnswers(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want Status
		ctr  Counter
	}{
		{ErrBusy, StatusResourceExhausted, RefusedBusy}, {ErrNoHandler, StatusUnimplemented, RefusedNoHandler},
		{ErrUnknownID, StatusUnimplemented, RefusedUnknownID}, {ErrWouldBlock, StatusInvalidArgument, RefusedMalformed},
	} {
		p := newPair(t, defaultConfig(), defaultFacts())
		p.open()
		p.rb.onMsg = func(Message) error { return tc.err }
		p.must(p.a.Publish(1, 32, true, []byte{1}, p.now))
		if errors.Is(tc.err, ErrBusy) {
			for i := 0; i < 12; i++ { // BUSY is sent again until the 9th send
				p.advance(3200)
			}
		}
		p.pump()
		if len(p.ra.results) != 1 || p.ra.results[0].Status != tc.want {
			t.Fatalf("%v: %v", tc.err, p.ra.log)
		}
		if p.b.Counter(tc.ctr) == 0 {
			t.Fatalf("%v: counter %v is 0", tc.err, tc.ctr)
		}
	}
}

func TestOnlyOneAcknowledgedInFlight(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.must(p.a.Publish(1, 32, true, []byte{1}, p.now))
	if err := p.a.Publish(1, 32, true, []byte{2}, p.now); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("second: %v", err)
	}
	p.must(p.a.Publish(2, 32, true, []byte{3}, p.now)) // another channel has its own position
	p.pump()
	if !p.ra.has(EventCanSend) || len(p.ra.results) != 2 {
		t.Fatalf("a: %v", p.ra.log)
	}
}

func TestRetransmissionAndLoss(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	lost := 1
	p.drop = func(from byte, u []byte) bool {
		if from == 'a' && u[0] == 0x12 && lost > 0 {
			lost--
			return true
		}
		return false
	}
	p.must(p.a.Publish(1, 32, true, []byte{1}, p.now))
	p.pump()
	p.advance(2000)
	if len(p.ra.results) != 1 || p.a.Counter(Retransmits) != 1 {
		t.Fatalf("a: %v retransmits %d", p.ra.log, p.a.Counter(Retransmits))
	}
	// everything lost: the session ends with RETRIES
	p.drop = func(byte, []byte) bool { return true }
	p.must(p.a.Publish(1, 32, true, []byte{2}, p.now))
	p.pump()
	for i := 0; i < 8; i++ {
		p.advance(8000)
	}
	if !p.ra.has(EventLost) || p.ra.results[len(p.ra.results)-1].Status != StatusUnavailable {
		t.Fatalf("a: %v", p.ra.log)
	}
}
