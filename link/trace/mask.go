package trace

// Mask chooses the groups of events a hook gets. 0 gives none.
type Mask uint8

// The groups. Items can be a thousand a call and Packets one for each unit, so
// both are off by default.
const (
	Session Mask = 1 << iota // SessionOpen and SessionLost
	Calls                    // the events of the kinds PUBLISH, REQUEST, REPLY and CANCEL
	Items                    // the events of the kinds ITEM, END, RITEM, GRANT and RGRANT
	Packets                  // PktOut, PktIn and PktDrop

	// DefaultMask is Session and Calls.
	DefaultMask = Session | Calls
	// AllMask is every group.
	AllMask = Session | Calls | Items | Packets
)

// lastCallKind is the kind of CANCEL, the last that belongs to the group Calls.
const lastCallKind = 3

// Group returns the group of the event: Session, Packets, or Calls or Items by
// the kind of the message.
func (e Event) Group() Mask {
	switch e.Code {
	case SessionOpen, SessionLost:
		return Session
	case PktOut, PktIn, PktDrop:
		return Packets
	}
	if e.Kind <= lastCallKind {
		return Calls
	}
	return Items
}
