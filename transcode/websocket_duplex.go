package transcode

// websocket_duplex.go is the handle a handler of a client-streaming or
// bidirectional method uses.

import "context"

// Duplex is the handle of a call that receives a stream of messages over a
// WebSocket. It is what [Stream] is for the other direction, and like it has no
// way to reach the connection: a handler reads, writes and returns, and the
// gateway decides the status and the Close.
type Duplex struct {
	s *session
}

// Recv returns the next request message as the raw body the codec decodes: what
// the HTTP body would be for the same rule (protocol 6.4.6). It returns io.EOF
// after the client's "end". Any other error means the call is over, and the
// handler should return it.
//
// A frame the gateway cannot accept ends the call itself; Recv then returns the
// failure the call ended with.
func (d *Duplex) Recv() ([]byte, error) { return d.s.nextRequest() }

// Next is [Duplex.Recv] with the URL-bound part of the call applied: the call
// it returns is the one the handler received, with Body set to the message.
// A handler that decodes a body from a call, with captures read from the same
// call, decodes each message the way it decodes a body over HTTP.
func (d *Duplex) Next() (*Call, error) {
	body, err := d.Recv()
	if err != nil {
		return nil, err
	}
	return d.s.call.WithBody(body), nil
}

// Send writes one response message, already encoded. It waits while the send
// queue is full. A client-streaming call sends exactly one, and a second is an
// error.
func (d *Duplex) Send(encoded []byte) error { return d.s.send(encoded) }

// SetTrailer sets a response trailer, which the status frame carries under its
// metadata name (protocol 6.4.5).
func (d *Duplex) SetTrailer(name, value string) { d.s.setTrailer(name, value) }

// Context ends when the call does: a status, a client disconnect, the deadline,
// the shutdown.
func (d *Duplex) Context() context.Context { return d.s.ctx }
