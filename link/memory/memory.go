package memory

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Option configures Connect and Use.
type Option func(*options)

type options struct{ require transport.Bits }

// WithRequire names the facts the caller requires (Ordered, Reliable); a wire
// that lacks one is refused with [transport.MissingError].
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

func collect(opts []Option) options {
	var o options
	for _, f := range opts {
		f(&o)
	}
	return o
}

// Connect takes the end over: closing the link closes it, and the other end
// goes down. A required fact the wire lacks, or a ctx that has ended, closes the
// end and returns the error.
func Connect(ctx context.Context, end *End, cfg link.Config, opts ...Option) (link.Link, error) {
	if err := ctx.Err(); err != nil {
		_ = end.Close()
		return nil, err
	}
	if err := transport.Check(end.Facts(), collect(opts).require); err != nil {
		_ = end.Close()
		return nil, err
	}
	return link.Start(end, cfg, link.Owned)
}

// Use borrows the end: closing the link leaves it as it was. An end serves one
// link at a time; the Up event of an end that is up is queued once, for the first link.
func Use(end *End, cfg link.Config, opts ...Option) (link.Link, error) {
	if err := transport.Check(end.Facts(), collect(opts).require); err != nil {
		return nil, err
	}
	return link.Start(end, cfg, link.Borrowed)
}
