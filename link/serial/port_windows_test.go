package serial

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sys/windows"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var (
	bg    = context.Background()
	pipes atomic.Int64
)

// pipe returns the two ends of a named pipe, opened for overlapped calls: it stands for the line, since Windows has no
// pseudo-terminal that opens as a COM port. The calls of the port are the same; the settings of the line are not tested.
func pipe(t *testing.T, flags uint32) (a, b windows.Handle) {
	t.Helper()
	name, err := windows.UTF16PtrFromString(fmt.Sprintf(`\\.\pipe\tpp-link-%d-%d`, os.Getpid(), pipes.Add(1)))
	if err != nil {
		t.Fatal(err)
	}
	a, err = windows.CreateNamedPipe(name, windows.PIPE_ACCESS_DUPLEX|flags, windows.PIPE_TYPE_BYTE|windows.PIPE_WAIT, 1, 4096, 4096, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err = windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, flags, 0)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func ports(t *testing.T) (a, b *port) {
	t.Helper()
	ha, hb := pipe(t, windows.FILE_FLAG_OVERLAPPED)
	made := make([]*port, 2)
	for i, h := range []windows.Handle{ha, hb} {
		p, err := newPort(h, nil, 128)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		made[i] = p
	}
	return made[0], made[1]
}

func next(t *testing.T, p *port, kind transport.EventKind) transport.Event {
	t.Helper()
	select {
	case ev, ok := <-p.Events():
		if !ok || ev.Kind != kind {
			t.Fatalf("got %+v (open %t), want kind %d", ev, ok, kind)
		}
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("no event within five seconds")
	}
	return transport.Event{}
}

func TestBytesGoBothWaysWhileBothRead(t *testing.T) {
	a, b := ports(t)
	next(t, a, transport.Up)
	next(t, b, transport.Up)
	data := bytes.Repeat([]byte{0, 1, 2, 0xFF, 0x1A, 0x0D}, 5000)
	for _, x := range [][2]*port{{a, b}, {b, a}} {
		res := make(chan error, 1)
		go func() { res <- x[0].Send(bg, data) }()
		var got []byte
		for len(got) < len(data) {
			got = append(got, next(t, x[1], transport.Received).Data...)
		}
		if err := <-res; err != nil || !bytes.Equal(got, data) {
			t.Fatalf("%v, %d bytes of %d", err, len(got), len(data))
		}
	}
}

func TestAWriteThatWaitsEndsWithItsContextAndWithClose(t *testing.T) {
	a, _ := ports(t) // nobody takes what the other end reads
	big := make([]byte, 1<<20)
	ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
	defer cancel()
	if err := a.Send(ctx, big); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	res := make(chan error, 1)
	go func() { res <- a.Send(bg, big) }()
	time.Sleep(50 * time.Millisecond)
	if err := errors.Join(a.Close(), a.Close()); err != nil {
		t.Fatal(err)
	}
	if err := <-res; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := a.Send(bg, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
}

func TestAnEndThatGoesAwayIsDown(t *testing.T) {
	a, b := ports(t)
	next(t, a, transport.Up)
	_ = b.Close()
	if ev := next(t, a, transport.Down); ev.Err == nil {
		t.Fatal("down without a reason")
	}
}

func TestLinksOverThePort(t *testing.T) {
	a, b := ports(t)
	var ls [2]link.Link
	for i, p := range []*port{a, b} {
		l, err := link.Start(p, soak.Config(), link.Owned)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		ls[i] = l
	}
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	for _, l := range ls {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("soak: %s", soak.Run(ctx, t, ls[0], ls[1], soak.Small()))
}

func TestWhatIsNoPortIsRefused(t *testing.T) {
	if got := devicePath("COM12"); got != `\\.\COM12` || devicePath(got) != got {
		t.Errorf("path %q", got)
	}
	if _, err := Connect(bg, "COM_NOT_THERE", link.NewConfig()); err == nil {
		t.Error("a port that is not there was opened")
	}
	null, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	if _, err := Use(null, link.NewConfig()); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("NUL: %v", err)
	}
	for flags, want := range map[uint32]bool{0: false, windows.FILE_FLAG_OVERLAPPED: true} {
		a, b := pipe(t, flags)
		if overlapped(a) != want || overlapped(b) != want {
			t.Errorf("flags %#x: overlapped %t and %t", flags, overlapped(a), overlapped(b))
		}
		_, _ = windows.CloseHandle(a), windows.CloseHandle(b)
	}
}
