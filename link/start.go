package link

import "github.com/the-protobuf-project/runtime-go/link/transport"

// Ownership says who closes the transport when the link closes.
type Ownership uint8

// Connect opens what it passes and Owns it; Use borrows what the caller has.
const (
	// Borrowed: the link never closes the transport. It is what Use passes.
	Borrowed Ownership = iota
	// Owned: closing the link closes the transport. It is what Connect passes.
	Owned
)

// Start builds the link over a transport, starts its owner goroutine and
// returns the contract type. It is the one function a transport package calls
// from its Connect and Use, after it checked the facts it was asked to require
// (see [transport.Check]); a program with a transport of its own calls it too.
// A configuration that the core refuses is [ErrInvalidArgument], and an Owned
// transport is closed again. The link reads the Events of the transport from
// the first, so a transport that is up has queued its Up event.
func Start(tr transport.Transport, cfg Config, own Ownership) (Link, error) {
	l, err := newLink(tr, cfg, own)
	if err != nil {
		if own == Owned && tr != nil {
			_ = tr.Close()
		}
		return nil, err
	}
	l.wg.Add(2)
	go l.writer()
	go l.run()
	return l, nil
}
