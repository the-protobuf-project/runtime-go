package drivers

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

// Pty is a pseudo-terminal pair: the master that the device program serves on, and the slave that the host opens by its path. The
// pair holds one more descriptor of the slave open, so that a host that closes and opens the slave between two sessions does not
// make the master see the end of the line.
type Pty struct {
	// Master is the master side, non-blocking.
	Master *os.File
	// Path is the path of the slave, /dev/ttysNNN.
	Path string
	hold *os.File
}

// OpenPty opens a pseudo-terminal pair with posix_openpt, grantpt and unlockpt done by hand (TIOCPTYGRANT, TIOCPTYUNLK, TIOCPTYGNAME).
func OpenPty() (*Pty, error) {
	fd, err := syscall.Open("/dev/ptmx", syscall.O_RDWR|syscall.O_NOCTTY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("/dev/ptmx: %w", err)
	}
	for _, req := range []uintptr{syscall.TIOCPTYGRANT, syscall.TIOCPTYUNLK} {
		if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), req, 0); e != 0 {
			_ = syscall.Close(fd)
			return nil, e
		}
	}
	var name [128]byte
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), syscall.TIOCPTYGNAME, uintptr(unsafe.Pointer(&name[0]))); e != 0 {
		_ = syscall.Close(fd)
		return nil, e
	}
	n := 0
	for n < len(name) && name[n] != 0 {
		n++
	}
	p := &Pty{Master: os.NewFile(uintptr(fd), "ptmx"), Path: string(name[:n])}
	if p.hold, err = os.OpenFile(p.Path, os.O_RDWR|syscall.O_NOCTTY, 0); err != nil {
		_ = p.Master.Close()
		return nil, err
	}
	return p, nil
}

// Close closes both descriptors.
func (p *Pty) Close() {
	_ = p.hold.Close()
	_ = p.Master.Close()
}
