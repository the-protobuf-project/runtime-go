package updates_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/updates"
	"github.com/the-protobuf-project/runtime-go/updates/internal/fake"
)

// rig is a host and a fake device at the two ends of a wire in memory.
type rig struct {
	t    *testing.T
	ctx  context.Context
	wire *memory.Wire
	dev  *fake.Device
	host *updates.Host

	mu   sync.Mutex
	recs []updates.Attempt
}

// fast makes the pauses of a run short.
var fast = updates.RunOptions{Poll: 20 * time.Millisecond}

func config() link.Config { return updates.Config(link.NewConfig(link.WithMaxPacket(244))) }

// newRig starts the device; adjust changes it before.
func newRig(t *testing.T, adjust func(*fake.Device), opts ...memory.WireOption) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	r := &rig{t: t, ctx: ctx, wire: memory.NewWire(opts...), dev: fake.New(testKey(t).Public().(ed25519.PublicKey), updates.Version{Major: 1})}
	if adjust != nil {
		adjust(r.dev)
	}
	devCtx, stop := context.WithCancel(ctx)
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		if err := r.dev.Run(devCtx, func() (link.Link, error) {
			if r.dev.Starts() > 0 { // a start drops the connection
				r.wire.Cut()
				r.wire.Restore()
			}
			return memory.Use(r.wire.B(), config())
		}); err != nil {
			t.Error("device:", err)
		}
	}()
	l, err := memory.Use(r.wire.A(), config())
	if err != nil {
		t.Fatal(err)
	}
	if r.host, err = updates.Use(l, updates.WithRecorder(r.record)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = l.Close()
		stop()
		<-gone
		_ = r.wire.Close()
		cancel()
	})
	return r
}

func (r *rig) record(a updates.Attempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, a)
}

// states is the states that the recorder saw, each once in a row.
func (r *rig) states() []updates.State {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []updates.State
	for i := range r.recs {
		if s := r.recs[i].State; s != updates.StateUnknown && (len(out) == 0 || out[len(out)-1] != s) {
			out = append(out, s)
		}
	}
	return out
}

// release makes a signed release of n bytes.
func release(t *testing.T, n int, v updates.Version) (*updates.Release, []byte) {
	t.Helper()
	image := make([]byte, n)
	for i := range image {
		image[i] = byte(i*7 + i>>8 + int(v.Build))
	}
	s, err := updates.Sign(updates.Manifest{ImageSize: uint32(n), ImageDigest: sha256.Sum256(image), Version: v, Hardware: 1}, 1, testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	rel, err := updates.NewRelease(s, bytes.NewReader(image), int64(n))
	if err != nil {
		t.Fatal(err)
	}
	return rel, image
}

// run runs attempt id and checks the outcome.
func (r *rig) run(rel *updates.Release, id uint32, opt updates.RunOptions, want updates.Outcome) updates.Attempt {
	r.t.Helper()
	a, err := r.host.Run(r.ctx, rel, id, opt)
	if err != nil || a.Outcome != want {
		r.t.Fatalf("outcome %v (%v), %v; want %v; errors %+v", a.Outcome, a.OutcomeReason, err, want, a.Errors)
	}
	return a
}

// until waits for cond.
func (r *rig) until(what string, cond func() bool) {
	r.t.Helper()
	for !cond() {
		if r.ctx.Err() != nil {
			r.t.Fatal("never:", what)
		}
		time.Sleep(time.Millisecond)
	}
}
