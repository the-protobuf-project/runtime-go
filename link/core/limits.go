package core

import "fmt"

// Limits of the wire formats and of the specification (sections 3.4, 4.2, 13).
const (
	minPacket       = 20
	minUnit         = 20
	maxUnit         = 65535
	maxU16          = 65535
	maxU8           = 255
	maxChannels     = 16
	maxNames        = 12256
	maxCodecs       = 8
	maxStreamWindow = 15
	ownVersion      = 1
	controlLimit    = 64 // largest payload on channel 0 (section 13)
	firstID         = 32 // first application id (section 7.2)
	maxCallID       = 65535
	maxDeadlineMs   = 2097151
)

// limits are the settings of the link with every "0 = default" resolved.
type limits struct {
	channels, maxPacket, maxMessage int
	txSlots, rxSlots, maxCalls      int
	fragWindow, streamWindow        int
	reassemblyMs, setupMs           uint64
	ackMs                           uint64 // 0: the default of the mode
	retries                         int    // 0: the default of the mode
}

// newLimits checks cfg and facts the way the C init does and resolves the defaults.
func newLimits(cfg *Config, facts Facts) (limits, error) {
	l := limits{
		channels: orDefault(cfg.Channels, 4), maxPacket: orDefault(cfg.MaxPacket, 244),
		maxMessage: orDefault(cfg.MaxMessage, 1024), txSlots: orDefault(cfg.TxSlots, 2),
		rxSlots: orDefault(cfg.RxSlots, 2), maxCalls: orDefault(cfg.MaxCalls, 4),
		fragWindow: orDefault(cfg.FragWindow, 8), streamWindow: cfg.StreamWindow,
		reassemblyMs: uint64(orDefault(cfg.ReassemblyTimeoutMs, 3000)),
		setupMs:      uint64(orDefault(cfg.SetupTimeoutMs, 10000)),
		ackMs:        uint64(cfg.AckTimeoutMs), retries: cfg.Retries,
	}
	bad := func(what string, v int) error {
		return fmt.Errorf("%w: %s %d", ErrInvalidArgument, what, v)
	}
	switch {
	case l.maxPacket < minPacket || l.maxPacket > maxU16:
		return l, bad("max_packet is not 20..65535:", l.maxPacket)
	case l.maxMessage < 1 || l.maxMessage > maxU16:
		return l, bad("max_message is not 1..65535:", l.maxMessage)
	case l.channels < 1 || l.channels > maxChannels:
		return l, bad("channels is not 1..16:", l.channels)
	case l.txSlots > maxU8 || l.rxSlots > maxU8 || l.maxCalls > maxU8 || l.fragWindow > maxU8:
		return l, bad("a slot, call or window count is above 255:", l.txSlots)
	case cfg.AckTimeoutMs < 0 || cfg.AckTimeoutMs > maxU16 || cfg.ReassemblyTimeoutMs < 0 ||
		cfg.ReassemblyTimeoutMs > maxU16:
		return l, bad("ack_timeout or reassembly_timeout is not 0..65535:", cfg.AckTimeoutMs)
	case cfg.Retries < 0 || cfg.Retries > maxU8:
		return l, bad("retries is not 0..255:", cfg.Retries)
	case cfg.SetupTimeoutMs < 0 || cfg.SetupTimeoutMs > 1<<31-1:
		return l, bad("setup_timeout is out of range:", cfg.SetupTimeoutMs)
	case cfg.NamesCount < 0 || cfg.NamesCount > maxNames:
		return l, bad("names_count is not 0..12256:", cfg.NamesCount)
	case len(cfg.NamesDigests) != 0 && len(cfg.NamesDigests) != cfg.NamesCount+1:
		return l, bad("digests do not match names_count:", len(cfg.NamesDigests))
	case len(cfg.Codecs) < 1 || len(cfg.Codecs) > maxCodecs:
		return l, bad("codecs are not 1..8:", len(cfg.Codecs))
	case l.streamWindow < 0 || l.streamWindow > maxStreamWindow:
		return l, bad("stream_window is not 0..15:", l.streamWindow)
	}
	b := newBinding(facts)
	if !b.accepts(facts.MTU) {
		return l, bad("mtu is below the minimum unit or above 65535:", facts.MTU)
	}
	return l, nil
}

func orDefault(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

// ackInitial is the first retransmission timeout (section 6.5).
func (l *limits) ackInitial(both bool) uint64 {
	switch {
	case l.ackMs > 0:
		return l.ackMs
	case both:
		return 2000
	}
	return 400
}

// ackCap is the largest retransmission timeout, never below the initial one (section 6.4).
func (l *limits) ackCap(both bool) uint64 {
	mode := uint64(3200)
	if both {
		mode = 8000
	}
	return max(l.ackInitial(both), mode)
}

// ackRetries is the number of retransmissions before the session is lost.
func (l *limits) ackRetries(both bool) int {
	switch {
	case l.retries > 0:
		return l.retries
	case both:
		return 2
	}
	return 5
}
