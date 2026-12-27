//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestUseBorrowsTheFileAndChangesNothing(t *testing.T) {
	master, path := openPty(t)
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rc, _ := f.SyscallConn()
	// The caller sets the line up; Use takes it as it is.
	rc.Control(func(fd uintptr) {
		if rerr := setRaw(int(fd), 9600, false); rerr != nil {
			t.Fatal(rerr)
		}
	})
	var before, after *unix.Termios
	var flBefore, flAfter int
	state := func() (*unix.Termios, int) {
		var tio *unix.Termios
		var fl int
		rc.Control(func(fd uintptr) {
			tio, _ = unix.IoctlGetTermios(int(fd), ioctlGetTermios)
			fl, _ = unix.FcntlInt(fd, unix.F_GETFL, 0)
			fl &= unix.O_ACCMODE | unix.O_NONBLOCK | unix.O_APPEND // the kernel sets other bits on its own (macOS: FWASWRITTEN)
		})
		return tio, fl
	}
	before, flBefore = state()
	tr, err := usePort(f, options{baud: 9600, mtu: 64})
	if err != nil {
		t.Fatal(err)
	}
	next(t, tr)
	toMaster(t, master, []byte("in"))
	if got := receive(t, tr, 2); !bytes.Equal(got, []byte("in")) {
		t.Fatalf("got %q", got)
	}
	if err := tr.(*port).Send(bg, []byte("out")); err != nil {
		t.Fatal(err)
	}
	if got := fromMaster(t, master, 3); string(got) != "out" {
		t.Fatalf("master got %q", got)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	after, flAfter = state()
	if *before != *after || flBefore != flAfter {
		t.Fatalf("Use changed the line: termios %+v -> %+v, flags %#x -> %#x", before, after, flBefore, flAfter)
	}
	if _, err := f.WriteString("still mine"); err != nil {
		t.Fatalf("the file after Close: %v", err)
	}
	if got := fromMaster(t, master, 10); string(got) != "still mine" {
		t.Fatalf("master got %q", got)
	}
}

func TestUseRefusesWhatIsNotATTY(t *testing.T) {
	null, _ := os.Open(os.DevNull)
	closed, _ := os.Open(os.DevNull)
	closed.Close()
	for name, f := range map[string]*os.File{"/dev/null": null, "closed": closed} {
		if _, err := usePort(f, options{mtu: 64}); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	null.Close()
	if _, err := Use(nil, link.NewConfig()); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("Use(nil): %v", err)
	}
}

func TestOptionsAreChecked(t *testing.T) {
	bad := [][]Option{{WithMTU(19)}, {WithMTU(65536)}, {WithBaud(0)}, {WithBaud(-9600)}}
	for _, o := range bad {
		if _, err := collect(o); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("%d options: %v", len(o), err)
		}
	}
	if _, err := collect([]Option{WithMTU(20), WithBaud(1), WithRTSCTS()}); err != nil {
		t.Errorf("good options: %v", err)
	}
	if _, err := collect([]Option{WithRequire(transport.Ordered)}); err != nil {
		t.Errorf("a line is ordered: %v", err)
	}
	err := func() error { _, err := collect([]Option{WithRequire(transport.Reliable)}); return err }()
	var me *transport.MissingError
	if !errors.As(err, &me) || !errors.Is(err, core.ErrUnsupported) || me.Missing != transport.Reliable {
		t.Errorf("a line is not reliable: %v", err)
	}
	if _, err := Connect(bg, "/dev/null/not-there", link.NewConfig()); err == nil {
		t.Error("a path that is not there was opened")
	}
	if _, err := openPort(os.DevNull, options{baud: 9600, mtu: 64}); err == nil {
		t.Error("/dev/null was opened as a serial line")
	}
}

func TestHardwareFlowControlAndSlowAndFastSpeeds(t *testing.T) {
	for _, baud := range []int{300, 9600, 230400} {
		_, p := pty(t, WithBaud(baud), WithRTSCTS())
		tio, err := unix.IoctlGetTermios(p.fd, ioctlGetTermios)
		if err != nil {
			t.Fatal(err)
		}
		// A pty has no flow control to turn on: its driver may keep CRTSCTS off.
		t.Logf("baud %d: speed %d, CRTSCTS %v", baud, speedOf(tio), tio.Cflag&unix.CRTSCTS != 0)
		if speedOf(tio) != baud {
			t.Errorf("speed %d, want %d", speedOf(tio), baud)
		}
	}
}

// A speed that has no constant goes through IOSSIOSPEED (macOS) or BOTHER
// (Linux). A pty has no UART: its driver may accept the call or refuse it with
// an errno, and either is a pass here; what is checked is that no call fails
// in any other way. Only a real UART shows that the speed is on the wire.
func TestNonStandardSpeedOnAPty(t *testing.T) {
	master, path := openPty(t)
	tr, err := openPort(path, options{baud: 250000, mtu: 64})
	var errno unix.Errno
	switch {
	case err == nil:
		defer tr.Close()
		t.Log("the pty accepted a speed of 250000")
		next(t, tr)
		toMaster(t, master, []byte("x"))
		receive(t, tr, 1)
	case errors.As(err, &errno):
		t.Logf("the pty refused a speed of 250000: %v", errno)
	default:
		t.Fatalf("unexpected error: %v", err)
	}
}
