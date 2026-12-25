// Package ws is the server side of RFC 6455, written by hand: the handshake, a
// frame reader that unmasks, reassembles and validates, a bounded writer, and
// the closing handshake.
//
// It knows nothing of transcoding. The transcoder reaches a call's messages
// through [Conn.Recv] and [Conn.Send], and ends it with [Conn.Close] or
// [Conn.Abort]; everything RFC 6455 asks of a server is done here, so a framing
// error is answered with its Close code before the caller learns of it.
//
// # Shape of a connection
//
// Three goroutines serve a started [Conn]: a reader that assembles messages
// into a bounded inbox, a writer that drains a bounded queue, and a pinger. The
// bounds are the backpressure of protocol 6.4.10. When the queue is full
// [Conn.Send] waits, so a slow client slows the handler. When the inbox is full
// the reader stops reading, which stops the client through TCP, and the idle
// timer is not armed while it waits, since silence then says nothing about the
// client.
//
// # Not here
//
// Extensions (there is no permessage-deflate: the limit on a message would have
// to apply after inflation), HTTP/2 (RFC 8441) and the client side.
package ws
