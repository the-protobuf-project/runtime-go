package updates_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/updates"
	"github.com/the-protobuf-project/runtime-go/updates/internal/fake"
)

var next = updates.Version{Major: 1, Build: 2}

func TestAnUpdateIsSentTriedAndConfirmed(t *testing.T) {
	r := newRig(t, nil)
	rel, image := release(t, 5000, next)
	a := r.run(rel, 7, fast, updates.OutcomeConfirmed)
	if got := r.dev.Image(); !bytes.Equal(got, image) {
		t.Errorf("the device holds %d other bytes", len(got))
	}
	if a.BytesSent != 5000 || a.Resent != 0 || a.Segments != 1 || a.Running != next || a.From != (updates.Version{Major: 1}) || a.To != next || r.dev.Starts() != 2 {
		t.Errorf("record %+v after %d starts", a, r.dev.Starts())
	}
	for name, at := range map[string]time.Time{"planned": a.Planned, "offered": a.Offered, "first byte": a.FirstByte, "last byte": a.LastByte, "applied": a.Applied, "ended": a.Ended} {
		if at.IsZero() {
			t.Errorf("no time for %s", name)
		}
	}
	if s := r.states(); s[0] != updates.StateOffered || !slices.Contains(s, updates.StateTrial) || s[len(s)-1] != updates.StateConfirmed {
		t.Errorf("the recorder saw %v", s)
	}
	if again := r.run(rel, 7, fast, updates.OutcomeConfirmed); again.BytesSent != 0 || r.dev.Starts() != 2 {
		t.Errorf("a repeat did something: %+v", again)
	}
}

func TestTheOldImageComesBack(t *testing.T) {
	rel, _ := release(t, 300, next)
	t.Run("asked", func(t *testing.T) {
		opt := fast
		opt.Trial = updates.TrialRevert
		if a := newRig(t, nil).run(rel, 7, opt, updates.OutcomeRolledBack); a.OutcomeReason != updates.ReasonHostRollback {
			t.Errorf("reason %v", a.OutcomeReason)
		}
	})
	t.Run("the image does not start", func(t *testing.T) {
		r := newRig(t, func(d *fake.Device) { d.DropsTrial = true })
		if a := r.run(rel, 7, fast, updates.OutcomeRolledBack); a.OutcomeReason != updates.ReasonTrialReset {
			t.Errorf("reason %v", a.OutcomeReason)
		}
	})
}

func TestARunCanStopBeforeTheEndAndGoOn(t *testing.T) {
	r := newRig(t, nil)
	rel, _ := release(t, 1000, next)
	opt := fast
	opt.NoApply = true
	r.run(rel, 7, opt, updates.OutcomeReady)
	opt = fast
	opt.Trial = updates.TrialLeave
	r.run(rel, 7, opt, updates.OutcomeTrial)
	if a := r.run(rel, 7, fast, updates.OutcomeConfirmed); a.BytesSent != 0 {
		t.Errorf("%d bytes were sent again", a.BytesSent)
	}
}

func TestAnUploadGoesOnWhereItStopped(t *testing.T) {
	r := newRig(t, nil)
	rel, image := release(t, 60000, next)
	ctx, stop := context.WithCancel(r.ctx)
	go func() {
		r.until("a part of the image", func() bool { return r.dev.Latest().Offset > 10000 })
		stop()
	}()
	first, err := r.host.Run(ctx, rel, 7, fast)
	if !errors.Is(err, context.Canceled) || first.Outcome != updates.OutcomeNone {
		t.Fatalf("%+v, %v", first, err)
	}
	second := r.run(rel, 7, fast, updates.OutcomeConfirmed)
	if second.BytesSent >= 50000 || !bytes.Equal(r.dev.Image(), image) {
		t.Errorf("the second run sent %d bytes of 60000", second.BytesSent)
	}
}

func TestCutsAndABadLinkDoNotEndAnUpdate(t *testing.T) {
	t.Run("cuts", func(t *testing.T) {
		r := newRig(t, nil)
		rel, image := release(t, 60000, next)
		go func() {
			for _, at := range []int64{5000, 20000, 40000} {
				r.until("the next cut", func() bool { return r.dev.Latest().Offset > at })
				r.wire.Cut()
				time.Sleep(5 * time.Millisecond)
				r.wire.Restore()
			}
		}()
		a := r.run(rel, 7, fast, updates.OutcomeConfirmed)
		if a.Segments < 2 || !bytes.Equal(r.dev.Image(), image) {
			t.Errorf("record %+v", a)
		}
	})
	t.Run("bad link", func(t *testing.T) {
		r := newRig(t, nil, memory.WithImpairment(memory.Mild(3)))
		rel, image := release(t, 6000, next)
		r.run(rel, 7, fast, updates.OutcomeConfirmed)
		if !bytes.Equal(r.dev.Image(), image) {
			t.Error("the image differs")
		}
	})
}

func TestABusyDeviceIsAskedAgain(t *testing.T) {
	r := newRig(t, func(d *fake.Device) { d.BusyOffers, d.BusyUploads = 2, 5 }) // three uploads that bring nothing would be a stall
	rel, _ := release(t, 1000, next)
	opt := fast
	opt.NoApply = true
	if a := r.run(rel, 7, opt, updates.OutcomeReady); a.Segments != 6 || a.ErrorCount != 0 {
		t.Errorf("%d uploads, errors %+v", a.Segments, a.Errors)
	}
}

func TestADeviceThatForgotTheAttemptIsNotUpdatedAgain(t *testing.T) {
	r := newRig(t, nil)
	rel, _ := release(t, 60000, next)
	go func() {
		r.until("a part of the image", func() bool { return r.dev.Latest().Offset > 5000 })
		r.dev.Forget()
	}()
	r.run(rel, 7, fast, updates.OutcomeLost)
}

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
