//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// pty opens a pair and returns the master and the transport over the slave,
// opened as Connect opens it.
func pty(t *testing.T, opts ...Option) (int, *port) {
	t.Helper()
	master, path := openPty(t)
	o, err := collect(opts)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := openPort(path, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return master, tr.(*port)
}

// next returns the next event of the transport, or fails the test after two seconds.
func next(t *testing.T, tr transport.Transport) transport.Event {
	t.Helper()
	select {
	case ev, ok := <-tr.Events():
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("no event within two seconds")
	}
	return transport.Event{}
}

// receive collects Received events until n bytes arrived.
func receive(t *testing.T, tr transport.Transport, n int) []byte {
	t.Helper()
	var got []byte
	for len(got) < n {
		ev := next(t, tr)
		if ev.Kind != transport.Received {
			t.Fatalf("event %+v while waiting for bytes", ev)
		}
		got = append(got, ev.Data...)
	}
	return got
}

// fromMaster reads n bytes the master side of the pty has been given.
func fromMaster(t *testing.T, fd, n int) []byte {
	t.Helper()
	got, buf := []byte{}, make([]byte, 4096)
	for deadline := time.Now().Add(3 * time.Second); len(got) < n; {
		m, err := unix.Read(fd, buf)
		switch {
		case err == nil:
			got = append(got, buf[:m]...)
		case errors.Is(err, unix.EAGAIN):
			if time.Now().After(deadline) {
				t.Fatalf("master got %d of %d bytes", len(got), n)
			}
			time.Sleep(time.Millisecond)
		default:
			t.Fatal(err)
		}
	}
	return got
}

// toMaster writes all of b on the master, whatever it takes.
func toMaster(t *testing.T, fd int, b []byte) {
	t.Helper()
	for len(b) > 0 {
		n, err := unix.Write(fd, b)
		switch {
		case err == nil:
			b = b[n:]
		case errors.Is(err, unix.EAGAIN):
			time.Sleep(time.Millisecond)
		default:
			t.Fatal(err)
		}
	}
}

// allBytes is every byte value once, the ones a tty translates included.
func allBytes() []byte {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}
