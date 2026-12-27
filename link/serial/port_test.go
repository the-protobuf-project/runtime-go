//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

var bg = context.Background()

func TestFactsAndUp(t *testing.T) {
	_, p := pty(t, WithMTU(244))
	if got, want := p.Facts(), (transport.Facts{MTU: 244, Ordered: true}); got != want {
		t.Fatalf("facts %+v, want %+v", got, want)
	}
	if ev := next(t, p); ev.Kind != transport.Up || ev.Size != 244 {
		t.Fatalf("first event %+v", ev)
	}
}

func TestOpenSetsRawModeAt8N1(t *testing.T) {
	_, p := pty(t, WithBaud(57600))
	tio, err := unix.IoctlGetTermios(p.fd, ioctlGetTermios)
	if err != nil {
		t.Fatal(err)
	}
	if tio.Iflag&(unix.ICRNL|unix.INLCR|unix.IGNCR|unix.IXON|unix.IXOFF|unix.ISTRIP|unix.BRKINT) != 0 ||
		tio.Oflag&unix.OPOST != 0 || tio.Lflag&(unix.ICANON|unix.ECHO|unix.ISIG|unix.IEXTEN) != 0 {
		t.Errorf("not raw: %#x %#x %#x", tio.Iflag, tio.Oflag, tio.Lflag)
	}
	if tio.Cflag&unix.CSIZE != unix.CS8 || tio.Cflag&(unix.PARENB|unix.CSTOPB|unix.CRTSCTS) != 0 ||
		tio.Cflag&(unix.CREAD|unix.CLOCAL) != unix.CREAD|unix.CLOCAL {
		t.Errorf("not 8N1, no flow control, receiver on, local: %#x", tio.Cflag)
	}
	if tio.Cc[unix.VMIN] != 1 || tio.Cc[unix.VTIME] != 0 {
		t.Errorf("VMIN %d VTIME %d", tio.Cc[unix.VMIN], tio.Cc[unix.VTIME])
	}
	if got := speedOf(tio); got != 57600 {
		t.Errorf("speed %d, want 57600", got)
	}
	fl, err := unix.FcntlInt(uintptr(p.fd), unix.F_GETFL, 0)
	if err != nil || fl&unix.O_NONBLOCK == 0 {
		t.Errorf("not non-blocking: flags %#x, %v", fl, err)
	}
}

func TestBytesPassRawBothWays(t *testing.T) {
	master, p := pty(t)
	next(t, p) // Up
	data := allBytes()
	toMaster(t, master, data)
	if got := receive(t, p, len(data)); !bytes.Equal(got, data) {
		t.Fatalf("line to link: %x", got)
	}
	if err := p.Send(bg, data); err != nil {
		t.Fatal(err)
	}
	if got := fromMaster(t, master, len(data)); !bytes.Equal(got, data) {
		t.Fatalf("link to line: %x", got)
	}
}

func TestUnitsOfSeveralSendersDoNotInterleave(t *testing.T) {
	master, p := pty(t)
	var wg sync.WaitGroup
	for g := byte(1); g <= 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				if err := p.Send(bg, bytes.Repeat([]byte{g}, 100)); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	got := fromMaster(t, master, 4000)
	wg.Wait()
	for i := 0; i < 4000; i += 100 {
		if !bytes.Equal(got[i:i+100], bytes.Repeat(got[i:i+1], 100)) {
			t.Fatalf("units mixed at %d", i)
		}
	}
}

func TestSendWaitsForALineThatDoesNotTake(t *testing.T) {
	_, p := pty(t) // the master is never read
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Send(ctx, make([]byte, 1<<20)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Send ignored its context")
	}
}

func TestCloseEndsABlockedSendAndAReadAndClosesTheDescriptor(t *testing.T) {
	_, p := pty(t)
	next(t, p)
	res := make(chan error, 1)
	go func() { res <- p.Send(bg, make([]byte, 1<<20)) }()
	time.Sleep(50 * time.Millisecond) // the reader is blocked, and the writer is waiting for room
	start := time.Now()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-res; !errors.Is(err, ErrClosed) {
		t.Fatalf("blocked Send: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Close took long")
	}
	if _, ok := <-p.Events(); ok {
		t.Fatal("Events not closed")
	}
	if err := p.Send(bg, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Send after Close: %v", err)
	}
	if _, err := unix.FcntlInt(uintptr(p.fd), unix.F_GETFL, 0); !errors.Is(err, unix.EBADF) {
		t.Fatalf("the descriptor is still open: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestHangUpIsDown(t *testing.T) {
	master, p := pty(t)
	next(t, p)
	unix.Close(master)
	ev := next(t, p)
	if ev.Kind != transport.Down || ev.Err == nil {
		t.Fatalf("got %+v", ev)
	}
	if _, ok := <-p.Events(); ok {
		t.Fatal("Events not closed after Down")
	}
}
