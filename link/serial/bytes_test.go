//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// OpenBytes is Connect without Link: the bytes of the line come out as they are and Send writes them as they are.
func TestOpenBytesPassesRawBytes(t *testing.T) {
	master, path := openPty(t)
	tr, err := OpenBytes(path, WithBaud(57600))
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	if ev := next(t, tr); ev.Kind != transport.Up {
		t.Fatalf("first event %+v", ev)
	}
	toMaster(t, master, []byte("S6\rO\r"))
	if got := string(receive(t, tr, 5)); got != "S6\rO\r" {
		t.Errorf("received %q", got)
	}
	if err := tr.Send(bg, []byte("t1230\r")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	var got []byte
	for len(got) < 6 {
		n, err := unix.Read(master, buf)
		if err == nil {
			got = append(got, buf[:n]...)
		}
	}
	if string(got) != "t1230\r" {
		t.Errorf("the line carried %q", got)
	}
	if _, err := OpenBytes(path, WithBaud(-1)); err == nil {
		t.Error("a speed below zero was taken")
	}
}

// UseBytes takes a tty the caller opened and does not close it; a missing tty is INVALID_ARGUMENT.
func TestUseBytesKeepsTheTty(t *testing.T) {
	master, path := openPty(t)
	_ = master
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tr, err := UseBytes(f)
	if err != nil {
		t.Fatal(err)
	}
	if ev := next(t, tr); ev.Kind != transport.Up {
		t.Fatalf("first event %+v", ev)
	}
	_ = tr.Close()
	if _, err := f.Stat(); err != nil {
		t.Errorf("the tty was closed with the transport: %v", err)
	}
	if _, err := UseBytes(nil); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("no tty: %v", err)
	}
}
