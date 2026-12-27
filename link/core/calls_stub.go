package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

type issuedEntry struct{ timerAt uint64 }
type servedEntry struct{ timerAt uint64 }
type callLayer struct {
	issued []issuedEntry
	served []servedEntry
}

func (c *Core) initCalls()                                                           {}
func (c *Core) callsEnded()                                                          {}
func (c *Core) waitingForPosition(ch int) bool                                       { return false }
func (c *Core) nextForPosition(ch int) *txMsg                                        { return nil }
func (c *Core) callAdmitRequest(h *wire.Header) int                                  { return -1 }
func (c *Core) callAdmitStream(kind uint8, h *wire.Header) int                       { return -1 }
func (c *Core) callAbandoned(h wire.Header)                                          {}
func (c *Core) resendOnBusy(m *txMsg) bool                                           { return true }
func (c *Core) beforeFirst(m *txMsg, now uint64)                                     {}
func (c *Core) finished(m *txMsg, outcome int)                                       { c.controlFinished(m, outcome) }
func (c *Core) issuedExpired(i int)                                                  {}
func (c *Core) servedExpired(i int)                                                  {}
func (c *Core) callDeliver(ch, kind uint8, h *wire.Header, p []byte, now uint64) int { return ackOK }
