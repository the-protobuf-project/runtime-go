package wire

// Splitter cuts a byte stream into frames and decodes them (spec.md section
// 4.4). It keeps one buffer of at most Fmax bytes and resynchronises at the next
// zero byte after garbage. It is not safe for concurrent use.
type Splitter struct {
	// fields: work package A (wire)
}

// NewSplitter returns a splitter for a binding whose own max_packet is
// maxPacket; withCRC adds the 4 trailer bytes to the size of a frame.
func NewSplitter(maxPacket int, withCRC bool) *Splitter { return &Splitter{} }

// Feed hands over a chunk of the stream. For each delimiter it calls emit once:
// with the decoded content and drop 0, or with nil and the reason COBS,
// FRAME_TOO_LONG or EMPTY_FRAME. The content is valid until emit returns.
func (s *Splitter) Feed(chunk []byte, emit func(content []byte, drop DropReason)) {}

// Reset clears the partial frame, as after an idle gap or a transport down.
func (s *Splitter) Reset() {}
