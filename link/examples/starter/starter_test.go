package starter_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/starter/device"
	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// lines is the lines a device says, safe for the goroutines that say them.
type lines struct {
	mu sync.Mutex
	v  []string
}

func (l *lines) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.v = append(l.v, s)
}

func (l *lines) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.v...)
}

// has counts the lines that contain s.
func has(v []string, s string) int {
	n := 0
	for _, x := range v {
		if strings.Contains(x, s) {
			n++
		}
	}
	return n
}

// TestBoundsAgainstTheGoDevice runs the case bounds of the starter README, the one every runtime's worker builds the
// same way, over a wire in memory: twelve steps at the limits and just outside them, and the lines of the device
// that the README names (an interval line for each accepted ConfigureReporting, a refused line for each refusal).
func TestBoundsAgainstTheGoDevice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	w := memory.NewWire()
	defer w.Close()
	hl, err := memory.Connect(ctx, w.A(), host.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hl.Close() }()
	dl, err := memory.Connect(ctx, w.B(), device.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dl.Close() }()
	var said lines
	stop, err := device.New(dl, said.add).Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var out bytes.Buffer
	if err := host.Bounds(ctx, hl, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	checkBounds(t, got, said.all())
}

// checkBounds checks the lines of a run of the case bounds at both ends.
func checkBounds(t *testing.T, hostLines, deviceLines []string) {
	t.Helper()
	for i := 1; i <= 12; i++ {
		if want := fmt.Sprintf("host: bounds %d: ok", i); has(hostLines, want) != 1 {
			t.Errorf("the host says %d lines %q", has(hostLines, want), want)
		}
	}
	if has(hostLines, "host: bounds passed") != 1 || has(hostLines, "FAILED") != 0 {
		t.Errorf("the host did not pass: %v", hostLines)
	}
	if n := has(deviceLines, "interval "); n != 3 {
		t.Errorf("the device accepted %d intervals, want 3 (steps 1 to 3): %v", n, deviceLines)
	}
	for _, want := range []string{"interval 1000 ms", "interval 60000 ms", "interval 100 ms"} {
		if has(deviceLines, want) != 1 {
			t.Errorf("the device said %d lines %q: %v", has(deviceLines, want), want, deviceLines)
		}
	}
	if n, m := has(deviceLines, "refused ConfigureReporting"), has(deviceLines, "refused ReplayReadings"); n != 4 || m != 3 {
		t.Errorf("the device refused %d intervals and %d counts, want 4 and 3: %v", n, m, deviceLines)
	}
}

// TestHostAgainstTheGoDevice runs the eight phases of the host against the device
// written on the generated code of the role device, over a wire in memory. It takes
// the time the phases take (a slow consumer, a deadline): about eight seconds.
func TestHostAgainstTheGoDevice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	w := memory.NewWire()
	defer w.Close()
	hl, err := memory.Connect(ctx, w.A(), host.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hl.Close() }()
	dl, err := memory.Connect(ctx, w.B(), device.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dl.Close() }()
	var said lines
	stop, err := device.New(dl, said.add).Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var out bytes.Buffer
	if err := host.Run(ctx, hl, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	for _, want := range []string{
		"host: table: 3 names, names digest 0xf96d1da9, schema digest 0x2dd3c53d",
		"host: session open: names agreed 3, schemas equal true",
		"host: PublishReading: 3 readings, ",
		"host: ConfigureReporting: asked 100 ms, answered 100 ms, status 0",
		"host: ConfigureReporting: readings now arrive every ",
		"host: ConfigureReporting: asked 50 ms, status 3, answered 0 ms",
		"host: ConfigureReporting: asked 61000 ms, status 3, answered 0 ms",
		"host: ReplayReadings: 10 items in order, ",
		"host: ReplayReadings: count 61 refused, status 3 (INVALID_ARGUMENT), 0 items",
		"host: ReplayReadings: count 0 refused, status 3 (INVALID_ARGUMENT), 0 items",
		"host: ReplayReadings: cancelled after the device offered an item, status 1 (CANCELLED)",
		"host: ReplayReadings: after the cancel, 5 items in order, ",
		"host: ReplayReadings: deadline passed after ",
		"host: ReplayReadings: after the deadline, 3 items in order, ",
		"host: all 8 phases passed",
	} {
		if has(got, want) != 1 {
			t.Errorf("the transcript has %d lines with %q", has(got, want), want)
		}
	}
	dev := said.all()
	for _, want := range []string{
		"interval 100 ms",
		"ReplayReadings served: 10 asked, 10 in the ring",
	} {
		if has(dev, want) != 1 {
			t.Errorf("the device said %d lines with %q: %v", has(dev, want), want, dev)
		}
	}
	// the two intervals outside the contract and the two counts are refused, and no line says that the device changed a value
	if n, m := has(dev, "refused ConfigureReporting"), has(dev, "refused ReplayReadings"); n != 2 || m != 2 {
		t.Errorf("the device refused %d intervals and %d counts, want 2 and 2: %v", n, m, dev)
	}
	if n := has(dev, "interval "); n != 1 {
		t.Errorf("the device accepted %d intervals, want 1 (100 ms): %v", n, dev)
	}
	// The cancel phase ends once as cancelled; the deadline phase as cancelled or as deadline exceeded.
	if n := has(dev, "ReplayReadings ended: "); n != 2 {
		t.Errorf("the device reported %d ended replays, want 2 (cancel, deadline): %v", n, dev)
	}
}
