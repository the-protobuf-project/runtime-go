//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"context"
	"os"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
)

// ptyLinks opens a pty pair and starts a link on each end: Connect on the
// slave, Use on the master.
func ptyLinks(t *testing.T, mtu int) (slave, master link.Link, file *os.File) {
	t.Helper()
	fd, path := openPty(t)
	dup, err := unix.Dup(fd)
	if err != nil {
		t.Fatal(err)
	}
	file = os.NewFile(uintptr(dup), "pty master")
	if slave, err = Connect(bg, path, soak.Config(), WithMTU(mtu)); err != nil {
		t.Fatal(err)
	}
	if master, err = Use(file, soak.Config(), WithMTU(mtu)); err != nil {
		t.Fatal(err)
	}
	return slave, master, file
}

func TestLinksOverAPtyPair(t *testing.T) {
	a, b, file := ptyLinks(t, 128)
	defer file.Close()
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	s := soak.Run(ctx, t, a, b, soak.Small())
	t.Logf("soak over a pty pair: %s", s)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Borrowed: the master is the caller's and is still open.
	if _, err := file.Write([]byte{0}); err != nil {
		t.Fatalf("the master of a closed link: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}
