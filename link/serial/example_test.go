package serial_test

import (
	"context"
	"os"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/serial"
)

// A device on a USB cable: the link opens the port and closes it again.
func ExampleConnect() {
	l, err := serial.Connect(context.Background(), "/dev/cu.usbmodem1101", link.NewConfig(),
		serial.WithBaud(921600), serial.WithMTU(244))
	if err != nil {
		return
	}
	defer l.Close()
}

// A program that opened the port for its own reasons lends it to Link.
func ExampleUse() {
	tty, err := os.OpenFile("/dev/ttyUSB0", os.O_RDWR, 0)
	if err != nil {
		return
	}
	defer tty.Close()
	// ... the program set the speed and the raw mode here: Use changes nothing ...
	l, err := serial.Use(tty, link.NewConfig(), serial.WithMTU(128))
	if err != nil {
		return
	}
	defer l.Close()
}
