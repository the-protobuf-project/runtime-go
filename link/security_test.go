package link_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	linkcrypto "github.com/the-protobuf-project/runtime-go/link/crypto"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

func secConfig(t testing.TB, id uint8, key byte) link.Config {
	t.Helper()
	p, err := linkcrypto.New()
	if err != nil {
		t.Fatal(err)
	}
	k := bytes.Repeat([]byte{key}, 32)
	return link.NewConfig(link.WithSecurity(&link.Security{Crypto: p, KeyID: id, Keys: func(want uint8, out *[32]byte) bool {
		copy(out[:], k)
		return want == id
	}}), link.WithNames(link.Names{Count: 2}, 0), link.WithTimeouts(20*time.Millisecond, 0, 300*time.Millisecond))
}

func TestProtectedLinksOpenAndCarryData(t *testing.T) {
	p := newPair(t, secConfig(t, 1, 5))
	top := link.Topic{ID: 32, Channel: 1, Acknowledged: true}
	sub, err := link.Subscribe[[]byte](ctx(t), p.b, top)
	if err != nil {
		t.Fatal(err)
	}
	if err := link.Publish(ctx(t), p.a, top, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if got := <-sub; string(got) != "hello" {
		t.Fatalf("got %q", got)
	}
	if p.a.Counters().Get(core.DropAuth) != 0 {
		t.Fatal("a clean session counted an AUTH drop")
	}
}

func TestWrongKeyIsRefusedAndNeverOpens(t *testing.T) {
	w := memory.NewWire()
	a, err := memory.Connect(context.Background(), w.A(), secConfig(t, 1, 5))
	if err != nil {
		t.Fatal(err)
	}
	b, err := memory.Connect(context.Background(), w.B(), secConfig(t, 1, 6))
	if err != nil {
		t.Fatal(err)
	}
	checkLeaks(t)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close(); w.Close() })
	for _, l := range []link.Link{a, b} {
		refused := false
		for end := time.After(5 * time.Second); !refused; {
			select {
			case ev := <-l.Events():
				if ev.Kind == link.EventOpen {
					t.Fatal("a session opened with different keys")
				}
				refused = ev.Kind == link.EventSecurityRefused && ev.Status == link.Code(8)
			case <-end:
				t.Fatal("no EventSecurityRefused with the status AUTH")
			}
		}
		if l.State() == link.StateOpen {
			t.Fatal("open")
		}
	}
}

func TestOneSideOffNeverOpens(t *testing.T) {
	w := memory.NewWire()
	a, err := memory.Connect(context.Background(), w.A(), secConfig(t, 1, 5))
	if err != nil {
		t.Fatal(err)
	}
	b, err := memory.Connect(context.Background(), w.B(), link.NewConfig(link.WithNames(link.Names{Count: 2}, 0)))
	if err != nil {
		t.Fatal(err)
	}
	checkLeaks(t)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close(); w.Close() })
	for end := time.After(5 * time.Second); ; {
		select {
		case ev := <-a.Events():
			if ev.Kind == link.EventSecurityDiffers {
				if a.State() == link.StateOpen || b.State() == link.StateOpen {
					t.Fatal("open")
				}
				return
			}
		case <-end:
			t.Fatal("no EventSecurityDiffers")
		}
	}
}

func TestSecurityWithoutAProviderIsRefused(t *testing.T) {
	w := memory.NewWire()
	defer w.Close()
	for _, s := range []*link.Security{{}, {Crypto: nil, Keys: func(uint8, *[32]byte) bool { return false }}} {
		if _, err := memory.Connect(context.Background(), w.A(), link.NewConfig(link.WithSecurity(s))); err == nil {
			t.Fatal("a link asked to protect with no provider was started")
		}
	}
}
