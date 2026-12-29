package updates_test

import (
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/updates"
	"github.com/the-protobuf-project/runtime-go/updates/internal/fake"
)

func TestHowARunEndsWithoutAnUpdate(t *testing.T) {
	rel, _ := release(t, 1000, next)
	t.Run("refused", func(t *testing.T) {
		r := newRig(t, func(d *fake.Device) { d.Running = updates.Version{Major: 9} })
		if a := r.run(rel, 7, fast, updates.OutcomeRefused); a.OutcomeReason != updates.ReasonDowngrade || a.BytesSent != 0 {
			t.Errorf("record %+v", a)
		}
	})
	t.Run("another key", func(t *testing.T) {
		r := newRig(t, func(d *fake.Device) { d.Key = make([]byte, 32) })
		if a := r.run(rel, 7, fast, updates.OutcomeRefused); a.OutcomeReason != updates.ReasonBadSignature {
			t.Errorf("reason %v", a.OutcomeReason)
		}
	})
	t.Run("stalled", func(t *testing.T) {
		if a := newRig(t, func(d *fake.Device) { d.Deaf = true }).run(rel, 7, fast, updates.OutcomeStalled); a.Segments != 3 {
			t.Errorf("%d uploads", a.Segments)
		}
	})
	t.Run("foreign, then cancelled", func(t *testing.T) {
		r := newRig(t, nil)
		opt := fast
		opt.NoApply = true
		r.run(rel, 7, opt, updates.OutcomeReady)
		if a := r.run(rel, 8, fast, updates.OutcomeForeign); a.Foreign != 7 {
			t.Errorf("attempt %d is in the way", a.Foreign)
		}
		if s, err := r.host.Cancel(r.ctx, 7); err != nil || s != updates.StateFailed {
			t.Fatal(s, err)
		}
		r.run(rel, 7, fast, updates.OutcomeCancelled)
		past, err := r.host.History(r.ctx, 8)
		if err != nil || len(past) != 1 || past[0].ID != 7 || past[0].Reason != updates.ReasonCancelled {
			t.Errorf("history %+v, %v", past, err)
		}
	})
	t.Run("an id used twice", func(t *testing.T) {
		r := newRig(t, nil)
		r.run(rel, 7, fast, updates.OutcomeConfirmed)
		other, _ := release(t, 500, updates.Version{Major: 2})
		r.run(other, 8, fast, updates.OutcomeConfirmed)
		if _, err := r.host.Run(r.ctx, other, 7, fast); err == nil {
			t.Error("attempt 7 took another manifest")
		}
	})
	t.Run("unreachable", func(t *testing.T) {
		r := newRig(t, nil)
		r.wire.Cut()
		opt := fast
		opt.Connect = 50 * time.Millisecond
		r.run(rel, 7, opt, updates.OutcomeUnreachable)
	})
}

func TestADeviceWithoutUpdatesIsUnsupported(t *testing.T) {
	w := memory.NewWire()
	defer func() { _ = w.Close() }()
	a, err := memory.Use(w.A(), config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	b, err := memory.Use(w.B(), config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	h, err := updates.Use(a)
	if err != nil {
		t.Fatal(err)
	}
	rel, _ := release(t, 100, next)
	if rec, err := h.Run(t.Context(), rel, 7, fast); err != nil || rec.Outcome != updates.OutcomeUnsupported {
		t.Errorf("%v, %v", rec.Outcome, err)
	}
	if _, err := h.Run(t.Context(), rel, 0, fast); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("attempt 0: %v", err)
	}
}
