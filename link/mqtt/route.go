package mqtt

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
