//go:build !darwin

package drivers

import (
	"errors"
	"os"
)

// Pty is a pseudo-terminal pair; this build has none.
type Pty struct {
	// Master is the master side.
	Master *os.File
	// Path is the path of the slave.
	Path string
}

// OpenPty reports that the benchmark program makes pseudo-terminals on macOS only.
func OpenPty() (*Pty, error) {
	return nil, errors.New("the pty of the benchmark program is written for macOS only")
}

// Close does nothing.
func (p *Pty) Close() {}
