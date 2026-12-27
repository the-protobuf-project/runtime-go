package vec

import (
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// LinkSpec is the link under test of a case: what the link lines say, with the
// defaults of vectors.md section 2.
type LinkSpec struct {
	Config   core.Config
	Facts    core.Facts
	Security bool // security=required: the link is a required side
	KeyID    uint8
	Keys     map[uint8][32]byte
}

// linkKeys collects the keys of the link lines of one case; a key given again
// replaces the earlier value.
type linkKeys map[string]string

func (k linkKeys) add(tokens []string) error {
	for _, t := range tokens {
		key, v, ok := strings.Cut(t, "=")
		if !ok || key == "" {
			return fmt.Errorf("expected key=value, found %q", t)
		}
		k[key] = v
	}
	return nil
}

// intKey reads a decimal key into dst when it is present.
func (k linkKeys) intKey(name string, dst *int) error {
	if v, ok := k[name]; ok {
		n, err := num(v)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		*dst = n
		delete(k, name)
	}
	return nil
}

func (k linkKeys) flagKey(name string, dst *bool) error {
	if v, ok := k[name]; ok {
		b, err := flag(v)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		*dst = b
		delete(k, name)
	}
	return nil
}

// build turns the keys into a spec. A key that is not part of "linkvec 1" is an
// error that names it.
func (k linkKeys) build() (LinkSpec, error) {
	s := LinkSpec{
		Config: core.Config{MaxPacket: 244, Channels: 4, MaxMessage: 1024, RxSlots: 2, TxSlots: 2, MaxCalls: 4,
			FragWindow: 8, ReassemblyTimeoutMs: 3000, SetupTimeoutMs: 10000, Codecs: []uint8{1}},
		Facts: core.Facts{MTU: 20, Boundaries: true, Integrity: true, Ordered: true, Reliable: true},
	}
	c, f := &s.Config, &s.Facts
	ints := map[string]*int{"max_packet": &c.MaxPacket, "mtu": &f.MTU, "channels": &c.Channels,
		"max_message": &c.MaxMessage, "rx_slots": &c.RxSlots, "tx_slots": &c.TxSlots, "max_calls": &c.MaxCalls,
		"frag_window": &c.FragWindow, "ack_timeout": &c.AckTimeoutMs, "retries": &c.Retries,
		"reassembly_timeout": &c.ReassemblyTimeoutMs, "setup_timeout": &c.SetupTimeoutMs,
		"names": &c.NamesCount, "stream_window": &c.StreamWindow}
	flags := map[string]*bool{"boundaries": &f.Boundaries, "integrity": &f.Integrity, "ordered": &f.Ordered,
		"reliable": &f.Reliable}
	for name, dst := range ints {
		if err := k.intKey(name, dst); err != nil {
			return s, err
		}
	}
	for name, dst := range flags {
		if err := k.flagKey(name, dst); err != nil {
			return s, err
		}
	}
	if err := k.lists(&s); err != nil {
		return s, err
	}
	if v, ok := k["security"]; ok {
		if v != "off" && v != "required" {
			return s, fmt.Errorf("security: expected off or required, found %q", v)
		}
		s.Security = v == "required"
		delete(k, "security")
	}
	if err := k.secKeys(&s); err != nil {
		return s, err
	}
	for key := range k {
		return s, fmt.Errorf("unknown link key %q", key)
	}
	return s, nil
}

// lists reads digests, schema and codecs.
func (k linkKeys) lists(s *LinkSpec) error {
	if v, ok := k["digests"]; ok && v != "-" {
		for _, d := range strings.Split(v, ",") {
			n, err := hex32(d)
			if err != nil {
				return fmt.Errorf("digests: %w", err)
			}
			s.Config.NamesDigests = append(s.Config.NamesDigests, n)
		}
	}
	delete(k, "digests")
	if v, ok := k["schema"]; ok {
		n, err := hex32(v)
		if err != nil {
			return fmt.Errorf("schema: %w", err)
		}
		s.Config.SchemaDigest = n
		delete(k, "schema")
	}
	if v, ok := k["codecs"]; ok {
		s.Config.Codecs = nil
		for _, d := range strings.Split(v, ",") {
			n, err := num(d)
			if err != nil || n > 255 {
				return fmt.Errorf("codecs: bad codec id %q", d)
			}
			s.Config.Codecs = append(s.Config.Codecs, uint8(n))
		}
		delete(k, "codecs")
	}
	return nil
}
