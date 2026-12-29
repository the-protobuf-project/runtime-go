package serial

import (
	"fmt"
	"os"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// The bits of DCB.Flags that x/sys has no name for.
const (
	dcbBinary     = 1 << 0 // Windows has no other mode
	dcbOutCTSFlow = 1 << 2
)

// The mode of a handle that was opened without FILE_FLAG_OVERLAPPED (FileModeInformation).
const (
	fileModeInformation  = 16
	fileSynchronousIO    = 0x10 | 0x20 // FILE_SYNCHRONOUS_IO_ALERT, FILE_SYNCHRONOUS_IO_NONALERT
	forever              = ^uint32(0)  // MAXDWORD
	deviceNamespace      = `\\.\`
	errNotOverlappedText = "the port was not opened with FILE_FLAG_OVERLAPPED"
)

// devicePath makes the name that CreateFile takes for every port: COM10 and above open only as \\.\COM10.
func devicePath(name string) string {
	if strings.HasPrefix(name, `\\`) {
		return name
	}
	return deviceNamespace + name
}

// openPort opens the COM port raw and for overlapped calls, and owns it. No other program can open it meanwhile.
func openPort(path string, o options) (transport.Transport, error) {
	fail := func(err error) (transport.Transport, error) {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	name, err := windows.UTF16PtrFromString(devicePath(path))
	if err != nil {
		return fail(err)
	}
	h, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return fail(err)
	}
	if err := setRaw(h, o.baud, o.hwflow); err != nil {
		_ = windows.CloseHandle(h)
		return nil, fmt.Errorf("link/serial: %s: %w", path, err)
	}
	p, err := newPort(h, nil, o.mtu)
	if err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	return p, nil
}

// usePort borrows the handle of an open COM port without changing it. A handle for synchronous calls is refused: a read
// that waits on it would hold back every write.
func usePort(tty *os.File, o options) (transport.Transport, error) {
	rc, err := tty.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("link/serial: %w: %w", link.ErrInvalidArgument, err)
	}
	h := windows.InvalidHandle
	if err := rc.Control(func(f uintptr) { h = windows.Handle(f) }); err != nil || h == windows.InvalidHandle {
		return nil, fmt.Errorf("link/serial: the file is closed: %w", link.ErrInvalidArgument)
	}
	var dcb windows.DCB
	dcb.DCBlength = uint32(unsafe.Sizeof(dcb))
	if err := windows.GetCommState(h, &dcb); err != nil {
		return nil, fmt.Errorf("link/serial: not a serial port: %w: %w", link.ErrInvalidArgument, err)
	}
	if !overlapped(h) {
		return nil, fmt.Errorf("link/serial: %s: %w", errNotOverlappedText, link.ErrInvalidArgument)
	}
	return newPort(h, tty, o.mtu)
}

// overlapped says whether the handle was opened for overlapped calls.
func overlapped(h windows.Handle) bool {
	var iosb windows.IO_STATUS_BLOCK
	var mode uint32
	err := windows.NtQueryInformationFile(h, &iosb, (*byte)(unsafe.Pointer(&mode)), uint32(unsafe.Sizeof(mode)), fileModeInformation)
	return err == nil && mode&fileSynchronousIO == 0
}

// setRaw sets 8N1 at the given speed, with no translation of bytes and no flow control unless hwflow, DTR and RTS on as
// an opened tty has them, and a read that returns as soon as one byte is there.
func setRaw(h windows.Handle, baud int, hwflow bool) error {
	var dcb windows.DCB
	dcb.DCBlength = uint32(unsafe.Sizeof(dcb))
	if err := windows.GetCommState(h, &dcb); err != nil {
		return err
	}
	dcb.BaudRate, dcb.ByteSize, dcb.Parity, dcb.StopBits = uint32(baud), 8, windows.NOPARITY, windows.ONESTOPBIT
	dcb.Flags = dcbBinary | windows.DTR_CONTROL_ENABLE
	if hwflow {
		dcb.Flags |= dcbOutCTSFlow | windows.RTS_CONTROL_HANDSHAKE
	} else {
		dcb.Flags |= windows.RTS_CONTROL_ENABLE
	}
	if err := windows.SetCommState(h, &dcb); err != nil {
		return err
	}
	// MAXDWORD twice and a constant below it: what is there at once, or else the first byte that comes (COMMTIMEOUTS).
	return windows.SetCommTimeouts(h, &windows.CommTimeouts{ReadIntervalTimeout: forever, ReadTotalTimeoutMultiplier: forever, ReadTotalTimeoutConstant: forever - 1})
}
