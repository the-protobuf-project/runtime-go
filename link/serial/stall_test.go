//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"context"
	"os"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/stall"
)

// TestStallRun is the measurement of link#22 over a pty pair: calls in a row while
// the other end publishes an acknowledged reading (set STALL_CALLS).
func TestStallRun(t *testing.T) {
	n := stall.Env("STALL_CALLS", 0)
	if n == 0 {
		t.Skip("STALL_CALLS is not set")
	}
	d, h, file := ptyLinksWith(t, 244, stall.Config(400*time.Millisecond))
	defer file.Close()
	ctx, cancel := context.WithTimeout(bg, 10*time.Minute)
	defer cancel()
	for _, l := range []link.Link{d, h} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	stall.Each(t, ctx, "go-host/go-device/serial-pty", h, d)
	_ = d.Close()
	_ = h.Close()
}

// ptyLinksWith is ptyLinks with the configuration cfg for both ends.
func ptyLinksWith(t *testing.T, mtu int, cfg link.Config) (slave, master link.Link, file *os.File) {
	t.Helper()
	fd, path := openPty(t)
	dup, err := unix.Dup(fd)
	if err != nil {
		t.Fatal(err)
	}
	file = os.NewFile(uintptr(dup), "pty master")
	if slave, err = Connect(bg, path, cfg, WithMTU(mtu)); err != nil {
		t.Fatal(err)
	}
	if master, err = Use(file, cfg, WithMTU(mtu)); err != nil {
		t.Fatal(err)
	}
	return slave, master, file
}
