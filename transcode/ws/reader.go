package ws

// reader.go reads messages: frames reassembled, unmasked and checked, with
// control frames answered as they arrive, even between the fragments of a
// message (RFC 6455 5.4).

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
	"time"
)

// Message is one assembled data message.
type Message struct {
	// Op is OpText or OpBinary.
	Op Opcode

	// Data is the payload, unmasked.
	Data []byte
}

// chunk is the most payload read between two arms of the idle timer.
const chunk = 64 << 10

// armRead sets the deadline of the next read: the idle timeout, or once a close
// has begun, the end of the window for the peer's Close.
//
// need is how many bytes the read takes at most. When they are already buffered
// the read cannot wait, and the timer, which costs more than the read, is left.
func (c *Conn) armRead(need int) {
	if c.br.Buffered() >= need {
		return
	}
	var deadline time.Time
	if c.cfg.IdleTimeout > 0 {
		deadline = time.Now().Add(c.cfg.IdleTimeout)
	}
	_ = c.nc.SetReadDeadline(deadline)
	// Checked again after setting, so a close that began meanwhile wins.
	if closeAt := c.closeDeadline.Load(); closeAt != 0 {
		_ = c.nc.SetReadDeadline(time.Unix(0, closeAt))
	}
}

// readError classifies a failed read: a deadline is idleness, or the end of the
// window of a close in progress.
func (c *Conn) readError(err error) error {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if c.closing.Load() {
			return ErrClosed
		}
		return ErrIdle
	}
	return err
}

// readMessage reads frames until one data message is whole.
//
// A message over the limit is refused on the header that would take it over,
// before its payload is read, fragments counted together.
func (c *Conn) readMessage() (Message, error) {
	var (
		op      Opcode
		buf     []byte
		checked int
		active  bool
	)
	for {
		c.armRead(maxHeader)
		h, err := readHeader(c.br)
		if err != nil {
			return Message{}, c.readError(err)
		}
		if h.op.control() {
			if controlErr := c.control(h); controlErr != nil {
				return Message{}, controlErr
			}
			continue
		}

		switch {
		case h.op == OpContinuation && !active:
			return Message{}, protocolError("continuation frame outside a message")
		case h.op != OpContinuation && active:
			return Message{}, protocolError("data frame inside a fragmented message")
		case h.op != OpContinuation:
			op, active = h.op, true
		}
		if int64(len(buf))+int64(h.length) > c.cfg.MaxMessage {
			return Message{}, &ProtocolError{Code: CloseTooBig, Reason: "message too big"}
		}

		pos := 0
		for left := int(h.length); left > 0; {
			n := min(left, chunk)
			c.armRead(n)
			start := len(buf)
			buf = slices.Grow(buf, n)[:start+n]
			if _, err = io.ReadFull(c.br, buf[start:]); err != nil {
				return Message{}, c.readError(err)
			}
			pos = unmask(h.mask, pos, buf[start:])
			left -= n
			if op == OpText {
				if checked, err = checkText(buf, checked, false); err != nil {
					return Message{}, err
				}
			}
		}
		if !h.fin {
			continue
		}
		if op == OpText {
			if _, err := checkText(buf, checked, true); err != nil {
				return Message{}, err
			}
		}
		return Message{Op: op, Data: buf}, nil
	}
}

// checkText validates buf from the first byte not yet checked, and returns how
// far it has been checked.
func checkText(buf []byte, checked int, final bool) (int, error) {
	n, ok := validPrefix(buf[checked:], final)
	if !ok {
		return checked, &ProtocolError{Code: CloseInvalidPayload, Reason: "text is not valid UTF-8"}
	}
	return checked + n, nil
}

// control reads and answers one control frame. A Close ends the read as a
// [*CloseError].
func (c *Conn) control(h header) error {
	var payload [125]byte
	p := payload[:h.length]
	if _, err := io.ReadFull(c.br, p); err != nil {
		return c.readError(err)
	}
	unmask(h.mask, 0, p)

	switch h.op {
	case OpPing:
		if !c.closing.Load() {
			select {
			case c.ctrl <- out{b: AppendFrame(nil, OpPong, p)}:
			default: // A pong is dropped when the writer is behind (RFC 6455 5.5.3).
			}
		}
		return nil
	case OpClose:
		return parseClose(p)
	}
	return nil // A Pong only resets the idle timer, which reading it did.
}

// parseClose checks the body of a client Close. A body of one byte, a code that
// no peer may send is a framing error; a reason that is not UTF-8 is invalid
// text like any other (RFC 6455 8.1).
func parseClose(p []byte) error {
	if len(p) == 0 {
		return &CloseError{}
	}
	if len(p) == 1 {
		return protocolError("close frame body of one byte")
	}
	code := int(binary.BigEndian.Uint16(p))
	if !closeCodeAllowed(code) {
		return protocolError("close code is not allowed")
	}
	if _, ok := validPrefix(p[2:], true); !ok {
		return &ProtocolError{Code: CloseInvalidPayload, Reason: "close reason is not valid UTF-8"}
	}
	return &CloseError{Code: code, Reason: string(p[2:])}
}

// closeCodeAllowed reports whether a peer may put the code in a Close: the
// registered codes of RFC 6455 7.4.1 and the IANA registry, and 3000-4999.
func closeCodeAllowed(code int) bool {
	switch {
	case code >= 1000 && code <= 1003, code >= 1007 && code <= 1014:
		return true
	}
	return code >= 3000 && code <= 4999
}
