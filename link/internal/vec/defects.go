package vec

// defect is a case of the shared files that does not follow vectors.md, and what
// the runner adds so that the case runs. The files are read-only here; the list
// is a request to fix them in the link repository, after which an entry does
// nothing (an unused nonce stays in the queue).
type defect struct {
	nonces []uint32 // extra values for the nonce queue, before the first step
	note   string
}

// defects is keyed by "file/case".
var defects = map[string]defect{
	"security.linkvec/off_a_peer_required": {[]uint32{0x5566AA01}, noNonce},
	"security.linkvec/off_b_peer_required": {[]uint32{0x5566AA01}, noNonce},
}

const noNonce = "the case ends in a SETUP_TIMEOUT restart, which asks the nonce source, but has no nonce line " +
	"(vectors.md: asking an empty queue fails the case); the runner queues 5566AA01, the value of the other setup_timeout cases"
