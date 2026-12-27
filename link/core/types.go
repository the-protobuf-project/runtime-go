package core

// State is the state of the session (spec.md section 8.1).
type State uint8

// The four states. A local close reports CLOSED at once.
const (
	StateClosed State = iota
	StateHello
	StateEstablished
	StateOpen
)

// String returns the state as the vector files write it, for example OPEN.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateHello:
		return "HELLO"
	case StateEstablished:
		return "ESTABLISHED"
	case StateOpen:
		return "OPEN"
	}
	return "?"
}

// Side says which table of open calls an operation names (spec.md section 7.4).
type Side uint8

// The two sides of a streaming call.
const (
	// Caller: the calls this side issued; it sends ITEMs and consumes RITEMs.
	Caller Side = iota
	// Callee: the calls this side serves; it consumes ITEMs and sends RITEMs.
	Callee
)

// Status is a final status of a call: a google.rpc.Code, 0..16 (spec.md section 7.5).
type Status uint8

// LostCause is why a session was lost (spec.md section 8.7).
type LostCause uint8

// The causes of a lost session. LOCAL_CLOSE has none: the application asked.
const (
	LostRetries LostCause = iota + 1
	LostCloseReceived
	LostPeerRestart
	LostTransportDown
	LostSetupTimeout
	LostMTU
	LostSecurity // the send counter was used up, or the crypto interface failed when a packet was sealed (spec.md section 8.7)
)

// PeerInfo is what the core knows about the peer (tpp_link_peer_info).
type PeerInfo struct {
	State         State
	Version       int  // agreed link version, 0 if none
	MaxPacket     int  // the peer's max_packet
	MaxMessage    int  // the peer's max_message
	FragWindow    int  // the peer's frag_window
	AgreedNames   int  // usable ids are 32..31+AgreedNames; 0 when the names differ
	SchemasEqual  bool // the schema digests are equal
	TxCodec       int  // codec id used for sending, -1 for none
	RxCodec       int  // codec id used for receiving, -1 for none
	StreamWindow  int  // the peer's stream window, 0 = no streaming
	StreamingUsed bool // both sides have a stream window of 1 or more
}
