package mqtt_test

import (
	"encoding/binary"
	"sync"
)

// wire reads the MQTT packets that cross a relay, one list for each direction,
// and keeps what the tests ask of them: what CONNECT and SUBSCRIBE say, what each
// PUBLISH is, and the most PUBLISH packets that were unacknowledged at once.
type wire struct {
	mu         sync.Mutex
	buf        map[[2]int][]byte
	Connects   []connectInfo
	Subs       []subInfo
	Pubs       []pubInfo // PUBLISH packets that clients sent
	PubsIn     int       // PUBLISH packets that the broker sent
	Acked      int
	PubacksOut int // PUBACK packets that clients sent (the receiver's acknowledgement of a PUBLISH)
	inflight   int
	Max        int // most unacknowledged PUBLISH packets of one connection at once
	Others     map[byte]int
}

type connectInfo struct {
	Conn                              int
	Flags                             byte
	SessionExpiry, RecvMax, MaxPacket int // -1 when the property is absent
	TopicAliasMax                     int
	ClientID                          string
}

type subInfo struct {
	Conn   int
	Filter string
	Opts   byte
}

type pubInfo struct {
	Conn     int
	Topic    string
	Payload  []byte
	Flags    byte
	PropsLen int
}

func newWire() *wire { return &wire{buf: map[[2]int][]byte{}, Others: map[byte]int{}} }

// tap is the function for a relay: conn counts the connections through it.
func (w *wire) tap(conn int, toBroker bool, data []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := [2]int{conn, 0}
	if toBroker {
		k[1] = 1
	}
	w.buf[k] = append(w.buf[k], data...)
	for {
		b := w.buf[k]
		n, m, i := 0, 1, 1
		for ; i < len(b) && i < 5; i++ {
			n += int(b[i]&0x7f) * m
			m *= 128
			if b[i]&0x80 == 0 {
				break
			}
		}
		if len(b) < 2 || i >= len(b) || len(b) < i+1+n {
			return
		}
		w.packet(conn, toBroker, b[0]>>4, b[0]&0x0f, b[i+1:i+1+n])
		w.buf[k] = b[i+1+n:]
	}
}

func str(b []byte) (string, []byte) {
	n := int(binary.BigEndian.Uint16(b))
	return string(b[2 : 2+n]), b[2+n:]
}

// varint reads a variable byte integer and returns it and the rest.
func varint(b []byte) (int, []byte) {
	n, m := 0, 1
	for i := 0; i < len(b); i++ {
		n += int(b[i]&0x7f) * m
		m *= 128
		if b[i]&0x80 == 0 {
			return n, b[i+1:]
		}
	}
	return n, nil
}

func (w *wire) packet(conn int, toBroker bool, typ, flags byte, body []byte) {
	switch {
	case typ == 1 && toBroker:
		w.connect(conn, body)
	case typ == 3 && toBroker:
		topic, rest := str(body)
		if flags&6 != 0 {
			rest = rest[2:]
		}
		pl, rest := varint(rest)
		w.Pubs = append(w.Pubs, pubInfo{conn, topic, append([]byte(nil), rest...), flags, pl})
		w.inflight++
		w.Max = max(w.Max, w.inflight)
	case typ == 3:
		w.PubsIn++
	case typ == 4 && !toBroker:
		w.Acked++
		w.inflight--
	case typ == 4 && toBroker:
		w.PubacksOut++
	case typ == 8 && toBroker:
		_, rest := body[:2], body[2:]
		pl, rest := varint(rest)
		rest = rest[pl:]
		for len(rest) > 0 {
			f, r := str(rest)
			w.Subs = append(w.Subs, subInfo{conn, f, r[0]})
			rest = r[1:]
		}
	default:
		w.Others[typ<<1|b2i(toBroker)]++
	}
}

func b2i(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// connect reads the CONNECT: flags, keep-alive and the properties of the test.
func (w *wire) connect(conn int, b []byte) {
	_, b = str(b) // "MQTT"
	w.inflight = 0
	ci := connectInfo{Conn: conn, Flags: b[1], SessionExpiry: -1, RecvMax: -1, MaxPacket: -1, TopicAliasMax: -1}
	b = b[4:] // level, flags, keep-alive
	n, b := varint(b)
	props := b[:n]
	for len(props) > 0 {
		id := props[0]
		props = props[1:]
		switch id {
		case 0x11:
			ci.SessionExpiry, props = int(binary.BigEndian.Uint32(props)), props[4:]
		case 0x27:
			ci.MaxPacket, props = int(binary.BigEndian.Uint32(props)), props[4:]
		case 0x21:
			ci.RecvMax, props = int(binary.BigEndian.Uint16(props)), props[2:]
		case 0x22:
			ci.TopicAliasMax, props = int(binary.BigEndian.Uint16(props)), props[2:]
		case 0x17, 0x19:
			props = props[1:]
		default:
			props = nil
		}
	}
	ci.ClientID, _ = str(b[n:])
	w.Connects = append(w.Connects, ci)
}
