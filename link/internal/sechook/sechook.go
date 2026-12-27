// Package sechook is the test-only hook of the vector step send_counter
// (vectors.md, "Protected sessions"): it sets the counter of the next SEALED
// packet that a keyed core builds. Link's own code never calls it.
//
// The package is under internal, so only code of this module can import it: a
// product, which is another module, cannot set a counter. The core registers its
// implementation here when it is set up.
package sechook

// SetSendCounter sets the counter of the next SEALED packet that the keyed core
// c builds and reports whether it could (c is a *core.Core and keyed). It is
// nil until package core is linked in.
var SetSendCounter func(c any, counter uint32) bool
