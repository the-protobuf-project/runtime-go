package peer

// tagTable says which tag names which open result (interop.md section 7, item
// 4): an acknowledged publish is found by its channel (one is in flight per
// channel), a ping by channel 0, a call by its call id.
type tagTable struct {
	calls map[int]uint32
	acked map[int]uint32
	ping  *uint32
}

func newTagTable() *tagTable {
	return &tagTable{calls: map[int]uint32{}, acked: map[int]uint32{}}
}

// beginPublish names the acknowledged publish on channel; false when one is
// already named there (nothing changed).
func (t *tagTable) beginPublish(channel int, tag uint32) bool {
	if _, busy := t.acked[channel]; busy {
		return false
	}
	t.acked[channel] = tag
	return true
}

// undoPublish takes back beginPublish when the link refused the publish.
func (t *tagTable) undoPublish(channel int) { delete(t.acked, channel) }

// beginPing names the ping; false when one is already named.
func (t *tagTable) beginPing(tag uint32) bool {
	if t.ping != nil {
		return false
	}
	t.ping = &tag
	return true
}

// undoPing takes back beginPing when the link refused the ping.
func (t *tagTable) undoPing() { t.ping = nil }

// addCall names the call that the link started with callID.
func (t *tagTable) addCall(callID int, tag uint32) { t.calls[callID] = tag }

// tagOf returns the tag of the call callID.
func (t *tagTable) tagOf(callID int) (uint32, bool) {
	tag, ok := t.calls[callID]
	return tag, ok
}

// callOf returns the call id that tag started.
func (t *tagTable) callOf(tag uint32) (int, bool) {
	for id, v := range t.calls {
		if v == tag {
			return id, true
		}
	}
	return 0, false
}

// take removes and returns the tag of a result: call id, else channel 0 for a
// ping, else the channel of an acknowledged publish.
func (t *tagTable) take(callID, channel int) (uint32, bool) {
	switch {
	case callID != 0:
		tag, ok := t.calls[callID]
		delete(t.calls, callID)
		return tag, ok
	case channel == 0:
		if t.ping == nil {
			return 0, false
		}
		tag := *t.ping
		t.ping = nil
		return tag, true
	}
	tag, ok := t.acked[channel]
	delete(t.acked, channel)
	return tag, ok
}

// clear forgets every tag (init, restart).
func (t *tagTable) clear() {
	clear(t.calls)
	clear(t.acked)
	t.ping = nil
}
