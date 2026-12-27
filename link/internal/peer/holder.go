package peer

import (
	"fmt"
	"os"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// holder is the link of the peer: the core, the config of the last init, the
// nonce series, the tag table and the listener. Init builds a fresh link,
// restart a new one with the same config.
type holder struct {
	tags   *tagTable
	lst    *listener
	nonces *nonces
	core   *core.Core
	params *initParams
	sec    *core.Security // set when the peer has a key: every link it builds is protected
}

func newHolder(line func(string)) *holder {
	tags := newTagTable()
	return &holder{tags: tags, lst: &listener{line: line, tags: tags}}
}

func (h *holder) build(p initParams, series *nonces) (*core.Core, error) {
	cfg := p.config()
	cfg.Security = h.sec
	c, err := core.New(cfg, p.facts(), series.next, h.lst)
	if err != nil {
		fmt.Fprintln(os.Stderr, "peer: the core refuses the settings:", err)
	}
	return c, err
}

// init builds a fresh link in CLOSED and returns its rc: -2, nothing changed,
// when the core refuses the settings.
func (h *holder) init(p initParams) int {
	series := &nonces{seed: p.seed, role: uint64(p.role)}
	c, err := h.build(p, series)
	if err != nil {
		if h.sec != nil { // a protected init that fails leaves no link (interop.md section 10.3)
			h.core, h.params, h.nonces = nil, nil, nil
			h.tags.clear()
		}
		return core.Code(err)
	}
	h.params, h.nonces, h.core = &p, series, c
	h.tags.clear()
	return 0
}

// restart is a reboot (interop.md section 2): transport_down at nowMs (its
// results and LOST are reported), the old link dropped, a new link with the
// config of the last init, up with the next nonce. The rc is that of the up.
func (h *holder) restart(nowMs uint64) int {
	_ = h.core.TransportDown(nowMs)
	h.tags.clear()
	c, err := h.build(*h.params, h.nonces)
	if err != nil {
		if h.sec != nil {
			h.core, h.params, h.nonces = nil, nil, nil
		}
		return core.Code(err)
	}
	h.core = c
	return core.Code(c.TransportUp(h.nonces.next(), nowMs))
}
