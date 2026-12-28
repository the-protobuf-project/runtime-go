package mqtt_test

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// tracer records every MQTT packet that crosses the relays, with the time
// (microseconds since the epoch, the clock the C programs of link#22 print too),
// the leg it crossed, the direction, the packet identifier and the Link packet it
// carries (control, channel, kind or status, seq).
type tracer struct {
	mu    sync.Mutex
	buf   map[string][]byte
	lines []string
}

func newTracer() *tracer { return &tracer{buf: map[string][]byte{}} }

// tap is the tap of a relay for the leg named leg.
func (tr *tracer) tap(leg string) func(int, bool, []byte) {
	return func(conn int, toBroker bool, data []byte) {
		now := time.Now().UnixMicro()
		dir := "broker->"
		if toBroker {
			dir = "->broker"
		}
		k := fmt.Sprintf("%s/%d/%s", leg, conn, dir)
		tr.mu.Lock()
		defer tr.mu.Unlock()
		b := append(tr.buf[k], data...)
		for {
			n, m, i := 0, 1, 1
			for ; i < len(b) && i < 5; i++ {
				n += int(b[i]&0x7f) * m
				m *= 128
				if b[i]&0x80 == 0 {
					break
				}
			}
			if len(b) < 2 || i >= len(b) || len(b) < i+1+n {
				break
			}
			tr.lines = append(tr.lines, fmt.Sprintf("%d %s %-9s %s", now, leg, dir, describe(b[0]>>4, b[0]&15, b[i+1:i+1+n])))
			b = b[i+1+n:]
		}
		tr.buf[k] = b
	}
}

// describe is one line for an MQTT packet.
func describe(typ, flags byte, body []byte) string {
	switch typ {
	case 3:
		if len(body) < 2 {
			return "PUBLISH short"
		}
		tl := int(body[0])<<8 | int(body[1])
		topic, rest := string(body[2:2+tl]), body[2+tl:]
		pid := 0
		if flags&6 != 0 {
			pid, rest = int(rest[0])<<8|int(rest[1]), rest[2:]
		}
		l := int(rest[0])
		return fmt.Sprintf("PUBLISH pid=%d %s %s", pid, topic[strings.LastIndex(topic, "/")+1:], linkPacket(rest[1+l:]))
	case 4:
		return fmt.Sprintf("PUBACK pid=%d", int(body[0])<<8|int(body[1]))
	}
	return fmt.Sprintf("type%d len=%d", typ, len(body))
}

// linkPacket names a Link packet: HELLO, DATA or ACK with channel, kind or status, seq.
func linkPacket(p []byte) string {
	if len(p) == 0 {
		return "empty"
	}
	switch (p[0] >> 4) & 3 {
	case 0:
		return fmt.Sprintf("HELLO n=%d", len(p))
	case 1:
		if len(p) >= 3 {
			return fmt.Sprintf("DATA ctrl=%02x ch=%d kind=%d seq=%d n=%d", p[0], p[1]>>4, p[1]&15, p[2], len(p))
		}
	case 2:
		if len(p) >= 3 {
			pr := ""
			if p[0]&1 != 0 {
				pr = "(progress)"
			}
			return fmt.Sprintf("ACK%s ch=%d st=%d seq=%d", pr, p[1]>>4, p[1]&15, p[2])
		}
	}
	return fmt.Sprintf("packet n=%d", len(p))
}

// write puts the lines, with the extra lines of other programs, in time order into path.
func (tr *tracer) write(t *testing.T, path string, extra ...string) {
	t.Helper()
	tr.mu.Lock()
	all := append(slices.Clone(tr.lines), extra...)
	tr.mu.Unlock()
	slices.SortStableFunc(all, func(a, b string) int {
		var x, y int64
		_, _ = fmt.Sscan(a, &x)
		_, _ = fmt.Sscan(b, &y)
		return int(x - y)
	})
	if err := os.WriteFile(path, []byte(strings.Join(all, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}
