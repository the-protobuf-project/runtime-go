package mqtt

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"
)

// hub is one MQTT client of this program: it dials, keeps the connection with
// the backoff of spec.md 4.7, and gives the ports (one for each device) what
// happens to it. A device has one port; a host has one for each device it hears.
type hub struct {
	o        options
	device   bool
	clientID string
	inTopic  string // device: the to-device topic of the device
	ctx      context.Context
	stop     context.CancelFunc
	wg       sync.WaitGroup

	mu      sync.Mutex
	cur     *conn // the connection that is up, or nil
	ports   map[string]*port
	starter func(id string, c *conn) *port // host: starts a link for a device that was heard, or nil
	closed  bool
}

func newHub(o options, device bool) (*hub, error) {
	h := &hub{o: o, device: device, ports: map[string]*port{}, clientID: o.clientID}
	h.ctx, h.stop = context.WithCancel(context.Background())
	if h.clientID == "" {
		h.clientID = o.deviceID
	}
	if !device && o.clientID == "" {
		var b [6]byte
		_, _ = rand.Read(b[:])
		h.clientID = "tpp-link-host-" + hex.EncodeToString(b[:])
	}
	if device {
		t, err := TopicName(o.prefix, o.deviceID, ToDevice)
		if err != nil {
			return nil, err
		}
		h.inTopic = t
	}
	return h, nil
}

// start runs the connection loop.
func (h *hub) start() {
	h.wg.Add(1)
	go h.run()
}

// run connects, waits for the end of the connection, and connects again.
func (h *hub) run() {
	defer h.wg.Done()
	wait := h.o.minWait
	for first := true; ; first = false {
		if !first && !h.sleep(wait) {
			return
		}
		c, err := h.connect(h.ctx)
		if err != nil {
			h.o.stats.Refused.Add(1)
			wait = min(wait*2, h.o.maxWait)
			continue
		}
		wait = h.o.minWait
		h.up(c)
		select {
		case <-c.dead:
		case <-h.ctx.Done():
			c.stop(reasonNormal)
		}
		code := c.why()
		h.down(c, code)
		if code == reasonTakenOver {
			h.emit(Event{Kind: EventTakenOver, Code: reasonTakenOver})
			return // two holders of one client identifier would take it from each other for ever
		}
	}
}

// sleep waits d; false when the hub is closed.
func (h *hub) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-h.ctx.Done():
		return false
	}
}

// up makes c the connection of every port.
func (h *hub) up(c *conn) {
	h.o.stats.Ups.Add(1)
	h.mu.Lock()
	h.cur = c
	for _, p := range h.ports {
		p.setWant(c)
	}
	h.mu.Unlock()
	h.emit(Event{Kind: EventUp})
}

// down ends c for every port: nothing is sent on it from now on.
func (h *hub) down(c *conn, code int) {
	h.o.stats.Downs.Add(1)
	h.mu.Lock()
	if h.cur == c {
		h.cur = nil
	}
	for _, p := range h.ports {
		p.setWant(nil)
	}
	h.mu.Unlock()
	h.emit(Event{Kind: EventDown, Code: byte(max(code, 0)), Err: c.cause})
}

// emit tells the application.
func (h *hub) emit(e Event) {
	if h.o.onEvent != nil {
		h.o.onEvent(e)
	}
}

// refusedWith reports an attempt that failed before transport up and returns err.
func (h *hub) refusedWith(code byte, err error) error {
	h.emit(Event{Kind: EventRefused, Code: code, Err: err})
	return err
}

// close ends the connection and the loop, and closes every port.
func (h *hub) close() {
	h.mu.Lock()
	h.closed = true
	ports := make([]*port, 0, len(h.ports))
	for _, p := range h.ports {
		ports = append(ports, p)
	}
	h.mu.Unlock()
	h.stop()
	h.wg.Wait()
	for _, p := range ports {
		p.shut()
	}
}

// filters are the topic filters of the subscriptions.
func (h *hub) filters() []string {
	if h.device {
		return []string{h.inTopic}
	}
	if len(h.o.devices) == 0 {
		return []string{h.o.prefix + "/+/" + FromDevice.String()}
	}
	out := make([]string, len(h.o.devices))
	for i, id := range h.o.devices {
		out[i], _ = TopicName(h.o.prefix, id, FromDevice)
	}
	return out
}

// topicLen is the length of the longest topic name this end publishes on, for U.
func (h *hub) topicLen() int {
	if h.device {
		return len(h.o.prefix) + 1 + len(h.o.deviceID) + 1 + len(FromDevice.String())
	}
	longest := MaxDeviceID
	if len(h.o.devices) > 0 {
		longest = 0
		for _, id := range h.o.devices {
			longest = max(longest, len(id))
		}
	}
	return len(h.o.prefix) + 1 + longest + 1 + len(ToDevice.String())
}

// deliver gives a received unit to the link of its device and returns when the
// link took it (the PUBACK follows), or when the unit is not for any link.
func (h *hub) deliver(c *conn, topic string, payload []byte) {
	id, ok := h.o.deviceID, topic == h.inTopic
	if !h.device {
		var err error
		id, err = ParseTopic(h.o.prefix, topic, FromDevice)
		ok = err == nil
	}
	if !ok {
		h.o.stats.Ignored.Add(1)
		return
	}
	h.mu.Lock()
	p := h.ports[id]
	if p == nil && h.starter != nil && !h.closed {
		h.mu.Unlock()
		p = h.starter(id, c)
		h.mu.Lock()
	}
	h.mu.Unlock()
	if p == nil {
		h.o.stats.Ignored.Add(1)
		return
	}
	p.hand(c, payload)
}
