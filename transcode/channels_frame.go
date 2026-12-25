package transcode

// channels_frame.go reads the top level of a client frame of a channel
// connection (protocol 6.5.2): the channel number and the one key beside it. The
// value of the key is kept as it came, for the code that knows what it means.

import (
	"encoding/json"
	"math"
)

// chanKey is the one key a client frame has beside "channel".
type chanKey uint8

const (
	keyOpen chanKey = iota + 1
	keyMessage
	keyEnd
	keyCancel
	keyCredit
)

// chanFrame is a client frame that has the shape of protocol 6.5.2.
type chanFrame struct {
	n     uint32
	key   chanKey
	value []byte
}

// parseChannelFrame reads a text message. It is false for anything that is not
// a JSON object with a "channel" that is an integer from 1 to 2147483647 and
// exactly one other key of the list: a framing error, which closes the
// connection with 1002. A repeated key counts as two.
//
// The whole text is checked to be JSON first, so the scan after it can trust
// the structure and never has to validate a value, which for a message may be
// large.
func parseChannelFrame(data []byte) (chanFrame, bool) {
	var f chanFrame
	if !json.Valid(data) {
		return f, false
	}
	p := scan{data: data}
	if p.space(); !p.eat('{') {
		return f, false
	}
	haveChannel := false
	for {
		p.space()
		key, ok := p.key()
		if !ok {
			return f, false
		}
		p.space()
		p.eat(':')
		p.space()
		value := p.value()

		switch string(key) {
		case "channel":
			n, ok := smallInt(value)
			if haveChannel || !ok || n < 1 {
				return f, false
			}
			f.n, haveChannel = uint32(n), true
		case "open", "message", "end", "cancel", "credit":
			if f.key != 0 {
				return f, false
			}
			f.key, f.value = keyOf(string(key)), value
		default:
			return f, false
		}

		if p.space(); p.eat(',') {
			continue
		}
		return f, haveChannel && f.key != 0
	}
}

// keyOf names a key of the list.
func keyOf(key string) chanKey {
	switch key {
	case "open":
		return keyOpen
	case "message":
		return keyMessage
	case "end":
		return keyEnd
	case "cancel":
		return keyCancel
	}
	return keyCredit
}

// smallInt reads a JSON number that is an integer from 0 to 2147483647 written
// as digits alone: 1.0 and 1e0 are numbers, but not integers by their text,
// which is what the two runtimes can agree on.
func smallInt(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 10 || (len(b) > 1 && b[0] == '0') {
		return 0, false
	}
	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	return n, n <= math.MaxInt32
}

// scan walks text already known to be valid JSON.
type scan struct {
	data []byte
	i    int
}

// peek is the next byte, 0 at the end.
func (p *scan) peek() byte {
	if p.i < len(p.data) {
		return p.data[p.i]
	}
	return 0
}

// space skips whitespace.
func (p *scan) space() {
	for c := p.peek(); c == ' ' || c == '\t' || c == '\n' || c == '\r'; c = p.peek() {
		p.i++
	}
}

// eat consumes c if it is next.
func (p *scan) eat(c byte) bool {
	if p.peek() != c {
		return false
	}
	p.i++
	return true
}

// key reads an object key, unescaped.
func (p *scan) key() ([]byte, bool) {
	if p.peek() != '"' {
		return nil, false
	}
	raw := p.value()
	for _, c := range raw {
		if c == '\\' {
			var key string
			if json.Unmarshal(raw, &key) != nil {
				return nil, false
			}
			return []byte(key), true
		}
	}
	return raw[1 : len(raw)-1], true
}

// value skips one value and returns its text.
func (p *scan) value() []byte {
	start := p.i
	depth := 0
	for p.i < len(p.data) {
		switch c := p.data[p.i]; {
		case c == '"':
			p.i++
			for p.i < len(p.data) && p.data[p.i] != '"' {
				if p.data[p.i] == '\\' {
					p.i++
				}
				p.i++
			}
			p.i++
			if depth == 0 {
				return p.data[start:min(p.i, len(p.data))]
			}
			continue
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			if depth == 0 {
				return p.data[start:p.i]
			}
			depth--
			if depth == 0 {
				p.i++
				return p.data[start:p.i]
			}
		case depth == 0 && (c == ',' || c == ' ' || c == '\t' || c == '\n' || c == '\r'):
			return p.data[start:p.i]
		}
		p.i++
	}
	return p.data[start:]
}
