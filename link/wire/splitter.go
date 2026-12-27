package wire

import "bytes"

// Splitter cuts a byte stream into frames and decodes them (spec.md section
// 4.4). It keeps one buffer of at most Fmax bytes and resynchronises at the next
// zero byte after garbage. It is not safe for concurrent use.
type Splitter struct {
	fmax     int
	buf      []byte // the frame so far, at most fmax bytes
	out      []byte // the decoded content handed to emit
	overflow bool
}

// NewSplitter returns a splitter for a binding whose own max_packet is
// maxPacket; withCRC adds the 4 trailer bytes to the size of a frame.
func NewSplitter(maxPacket int, withCRC bool) *Splitter {
	n := maxPacket
	if withCRC {
		n += TrailerSize
	}
	f := EncodedSize(n)
	return &Splitter{fmax: f, buf: make([]byte, 0, f), out: make([]byte, 0, f)}
}

// MaxFrame returns Fmax: the largest frame the splitter accepts, counting code
// bytes and not the delimiter.
func (s *Splitter) MaxFrame() int { return s.fmax }

// Feed hands over a chunk of the stream. For each delimiter it calls emit once:
// with the decoded content and drop 0, or with nil and the reason COBS,
// FRAME_TOO_LONG or EMPTY_FRAME. The content is valid until emit returns.
func (s *Splitter) Feed(chunk []byte, emit func(content []byte, drop DropReason)) {
	for len(chunk) > 0 {
		z := bytes.IndexByte(chunk, 0)
		if z < 0 {
			s.add(chunk)
			return
		}
		s.add(chunk[:z])
		chunk = chunk[z+1:]
		s.end(emit)
	}
}

// add appends bytes other than 00 to the frame; the bytes past Fmax set the
// overflow flag and are discarded until the next delimiter.
func (s *Splitter) add(p []byte) {
	if room := s.fmax - len(s.buf); len(p) > room {
		s.buf = append(s.buf, p[:room]...)
		s.overflow = true
		return
	}
	s.buf = append(s.buf, p...)
}

// end handles a delimiter: it classifies the frame and clears the state before
// emit runs, so that whatever emit does the next frame starts clean.
func (s *Splitter) end(emit func([]byte, DropReason)) {
	empty, tooLong := len(s.buf) == 0, s.overflow
	var err error
	s.out = s.out[:0]
	if !empty && !tooLong {
		s.out, err = DecodeCOBS(s.out, s.buf)
	}
	s.Reset()
	switch {
	case tooLong:
		emit(nil, DropFrameTooLong)
	case empty:
		emit(nil, DropEmptyFrame)
	case err != nil:
		emit(nil, DropCOBS)
	case len(s.out) == 0:
		emit(nil, DropEmptyFrame) // the frame 01 decodes to zero bytes
	default:
		emit(s.out, 0)
	}
}

// Reset clears the partial frame, as after an idle gap or a transport down.
func (s *Splitter) Reset() {
	s.buf = s.buf[:0]
	s.overflow = false
}
