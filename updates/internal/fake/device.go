package fake

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/updates"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// ChunkSize is the chunk size that the device asks for.
const ChunkSize = 64

// Attempt is one attempt as the device holds it.
type Attempt struct {
	updates.AttemptStatus
	body []byte
	slot []byte
}

// Device is the device. Set the exported fields before Run.
type Device struct {
	Key     ed25519.PublicKey // the one key, of any id
	Running updates.Version
	// BusyOffers and BusyUploads are how many offers and uploads are answered BUSY first.
	BusyOffers, BusyUploads int
	// Deaf makes uploads end without a byte kept.
	Deaf bool
	// DropsTrial makes the first restart fall back to the old image.
	DropsTrial bool

	mu      sync.Mutex
	log     []*Attempt // the newest last
	starts  int
	restart chan struct{}
	events  chan *updatesv1.PublishUpdateEventRequest
}

// New returns a device that runs version v and trusts key.
func New(key ed25519.PublicKey, v updates.Version) *Device {
	return &Device{Key: key, Running: v, restart: make(chan struct{}, 1), events: make(chan *updatesv1.PublishUpdateEventRequest, 64)}
}

// Run serves the device on the links that open makes, one for each start, until ctx ends.
func (d *Device) Run(ctx context.Context, open func() (link.Link, error)) error {
	for ctx.Err() == nil {
		l, err := open()
		if err != nil {
			return err
		}
		d.start()
		if err := d.serve(l); err != nil {
			return err
		}
		d.loop(ctx, l)
		_ = l.Close()
	}
	return nil
}

// loop publishes the changes of state until the device restarts.
func (d *Device) loop(ctx context.Context, l link.Link) {
	for {
		select {
		case e := <-d.events:
			c, cancel := context.WithTimeout(ctx, time.Second)
			_ = link.Publish(c, l, updates.DefaultTable().Event, e)
			cancel()
		case <-d.restart:
			time.Sleep(20 * time.Millisecond) // the reply goes out first
			return
		case <-ctx.Done():
			return
		}
	}
}

// start is what a device does when it starts: a slot marked for a trial runs, once.
func (d *Device) start() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.starts++
	a := d.latest()
	if a == nil {
		return
	}
	switch a.State {
	case updates.StateSwitching:
		if d.DropsTrial {
			d.DropsTrial = false
			d.set(a, updates.StateRolledBack, updates.ReasonTrialReset)
			return
		}
		d.Running = a.To
		d.set(a, updates.StateTrial, 0)
	case updates.StateTrial:
		d.Running = a.From
		d.set(a, updates.StateRolledBack, updates.ReasonTrialReset)
	default:
	}
}

// Latest is a copy of the latest attempt, or an idle one.
func (d *Device) Latest() updates.AttemptStatus {
	d.mu.Lock()
	defer d.mu.Unlock()
	if a := d.latest(); a != nil {
		return a.AttemptStatus
	}
	return updates.AttemptStatus{State: updates.StateIdle}
}

// Starts is how often the device started.
func (d *Device) Starts() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starts
}

// Forget empties the memory of the device.
func (d *Device) Forget() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.log = nil
}

// Image is what the slot of the latest attempt holds.
func (d *Device) Image() []byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]byte(nil), d.latest().slot...)
}

func (d *Device) latest() *Attempt {
	if len(d.log) == 0 {
		return nil
	}
	return d.log[len(d.log)-1]
}

func (d *Device) find(id int32) *Attempt {
	for _, a := range d.log {
		if a.ID == uint32(id) {
			return a
		}
	}
	return nil
}

// set changes the state and tells it.
func (d *Device) set(a *Attempt, s updates.State, why updates.Reason) {
	a.State, a.Reason = s, why
	select {
	case d.events <- &updatesv1.PublishUpdateEventRequest{AttemptId: int32(a.ID), State: updatesv1.UpdateState(s), Reason: updatesv1.UpdateReason(why)}:
	default:
	}
}

// busy counts one "not now" of left, while there are any.
func busy(left *int) bool {
	*left--
	return *left >= 0
}

// verify ends a download: ready when the digest fits.
func (d *Device) verify(a *Attempt) {
	if sha256.Sum256(a.slot) != a.ImageDigest {
		d.set(a, updates.StateFailed, updates.ReasonDigestMismatch)
		return
	}
	d.set(a, updates.StateReady, 0)
}
