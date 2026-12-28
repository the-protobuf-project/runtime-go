package sechook

// SetSendCounter sets the counter of the next SEALED packet that the keyed core
// c builds and reports whether it could (c is a *core.Core and keyed). It is
// nil until package core is linked in.
var SetSendCounter func(c any, counter uint32) bool
