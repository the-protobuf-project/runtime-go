package can

import (
	"bytes"
	"encoding/hex"
	"strconv"
)

// The text protocol of the Lawicel adapters (slcan), all of it FROM MEMORY and NOT RUN against an adapter: a command or a
// frame is one line that ends with CR. The adapter answers a command with CR, or with BEL when it refuses it, and a
// frame sent with "z" CR (11-bit) or "Z" CR (29-bit).

// slcanRates is the command that sets each nominal bit rate (S0 to S8).
var slcanRates = map[int]byte{10000: '0', 20000: '1', 50000: '2', 100000: '3', 125000: '4', 250000: '5', 500000: '6', 800000: '7', 1000000: '8'}

// slcanKind is what one line from the adapter is.
type slcanKind uint8

const (
	slcanIgnore  slcanKind = iota // an answer of a command (CR), a time stamp, a remote frame, or noise
	slcanFrame                    // a received data frame
	slcanConfirm                  // "z" or "Z": the adapter took a frame to send
	slcanBell                     // BEL: the adapter refused the last command
)

// slcanEncode makes the line of a frame: "t" and 3 hex digits of identifier, or "T" and 8; the length as one digit; the data in hex; CR.
// False for a frame the protocol has no word for (FD, more than 8 bytes).
func slcanEncode(f Frame) ([]byte, bool) {
	if f.FD || len(f.Data) > 8 {
		return nil, false
	}
	var b []byte
	if f.Ext {
		b = append(b, 'T')
		b = append(b, hexUpper(strconv.FormatUint(uint64(f.ID), 16), 8)...)
	} else {
		b = append(b, 't')
		b = append(b, hexUpper(strconv.FormatUint(uint64(f.ID), 16), 3)...)
	}
	b = append(b, byte('0'+len(f.Data)))
	b = append(b, bytes.ToUpper(hex.AppendEncode(nil, f.Data))...)
	return append(b, '\r'), true
}

// hexUpper pads s with zeros on the left to n digits and makes them upper case.
func hexUpper(s string, n int) []byte {
	for len(s) < n {
		s = "0" + s
	}
	return bytes.ToUpper([]byte(s))
}

// slcanDecode reads one line without its CR. A line that is not well formed is slcanIgnore.
func slcanDecode(line []byte) (Frame, slcanKind) {
	switch {
	case len(line) == 0:
		return Frame{}, slcanIgnore
	case line[0] == 7:
		return Frame{}, slcanBell
	case line[0] == 'z' || line[0] == 'Z':
		return Frame{}, slcanConfirm
	case line[0] != 't' && line[0] != 'T':
		return Frame{}, slcanIgnore
	}
	ext := line[0] == 'T'
	idn := 3
	if ext {
		idn = 8
	}
	if len(line) < 1+idn+1 {
		return Frame{}, slcanIgnore
	}
	id, err := strconv.ParseUint(string(line[1:1+idn]), 16, 32)
	n := int(line[1+idn]) - '0'
	if err != nil || n < 0 || n > 8 || len(line) != 2+idn+2*n || (!ext && id > 0x7FF) || (ext && id > 0x1FFFFFFF) {
		return Frame{}, slcanIgnore
	}
	data := make([]byte, n)
	if _, err := hex.Decode(data, line[2+idn:]); err != nil {
		return Frame{}, slcanIgnore
	}
	return Frame{ID: uint32(id), Ext: ext, Data: data}, slcanFrame
}

// slcanLines cuts a stream of bytes into lines: CR ends one, and a line that goes on past 40 bytes is noise and is dropped.
type slcanLines struct{ buf []byte }

// feed adds a chunk and returns the lines it completed, without their CR; BEL is a line of its own.
func (s *slcanLines) feed(chunk []byte) [][]byte {
	var out [][]byte
	for _, c := range chunk {
		switch {
		case c == '\r':
			out = append(out, append([]byte(nil), s.buf...))
			s.buf = s.buf[:0]
		case c == 7:
			out = append(out, []byte{7})
		case len(s.buf) >= 40:
			s.buf = s.buf[:0]
		default:
			s.buf = append(s.buf, c)
		}
	}
	return out
}
