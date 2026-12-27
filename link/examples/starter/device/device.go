// Package device is a device of the starter written against the generated code
// of the role device: a ring of the last 60 readings, a reading published every
// interval, ConfigureReporting and ReplayReadings. It does what the C device of
// runtime-cpp does (the ramp from 10.00 degrees, the interval from 100 ms to 60 s,
// a count from 1 to 60) and says the same lines, so that a host cannot tell them
// apart; it exists to test the host and the generated code without a board.
package device

import (
	"context"
	"errors"
	"sync"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	thermo "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/device/acme/thermo/v1/link"
	table "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/device/link"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	ringSize        = 60
	defaultInterval = 500 * time.Millisecond
	minInterval     = 100 * time.Millisecond
	maxInterval     = 60 * time.Second
	rampLow         = 1000
	rampHigh        = 14999
	service         = "acme.thermo.v1.Thermometer"
)

// Config is the configuration of a device link: the table of the starter and the
// defaults of the runtime.
func Config() link.Config { return table.Config(link.NewConfig()) }

// Device is one device on one link.
type Device struct {
	svc   *thermo.Thermometer
	say   func(string)
	start time.Time

	mu       sync.Mutex
	ring     []*thermov1.Reading // the last readings, oldest first
	next     int32               // the value of the next reading
	interval time.Duration
	changed  chan struct{} // the interval changed
}

// New returns a device on l, which must have been made with [Config]. say gets
// the lines of the device (without the "device: " that a program puts in front); nil says nothing.
func New(l link.Link, say func(string)) *Device {
	if say == nil {
		say = func(string) {}
	}
	return &Device{svc: thermo.UseThermometer(l), say: say, start: time.Now(), next: rampLow,
		interval: defaultInterval, changed: make(chan struct{}, 1)}
}

// Start installs the two handlers and publishes a reading every interval until
// ctx ends or stop is called; stop waits for the publishing to end.
func (d *Device) Start(ctx context.Context) (stop func(), err error) {
	stopCfg, err := d.svc.ConfigureReporting.Serve(d.configure)
	if err != nil {
		return nil, err
	}
	stopReplay, err := d.svc.ReplayReadings.Serve(d.replay)
	if err != nil {
		stopCfg()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.publish(ctx)
	}()
	return func() { cancel(); <-done; stopCfg(); stopReplay() }, nil
}

// take reads the sensor: the next point of the ramp and the uptime.
func (d *Device) take() *thermov1.Reading {
	d.mu.Lock()
	defer d.mu.Unlock()
	r := &thermov1.Reading{CentiCelsius: d.next, Uptime: durationpb.New(time.Since(d.start))}
	if d.next >= rampHigh {
		d.next = rampLow
	} else {
		d.next++
	}
	if len(d.ring) == ringSize {
		d.ring = d.ring[1:]
	}
	d.ring = append(d.ring, r)
	return r
}

// publish takes a reading every interval and publishes it while the session is open.
func (d *Device) publish(ctx context.Context) {
	timer := time.NewTimer(d.current())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.changed: // the new interval counts from the answer
			timer.Reset(d.current())
		case <-timer.C:
			r := d.take()
			if err := d.svc.PublishReading.Publish(ctx, &thermov1.PublishReadingRequest{Reading: r}); err != nil && !errors.Is(err, link.ErrNotOpen) && ctx.Err() == nil {
				d.say(service + ".PublishReading: " + err.Error())
			}
			timer.Reset(d.current())
		}
	}
}

// current is the interval now.
func (d *Device) current() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.interval
}
