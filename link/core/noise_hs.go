package core

// noiseName is the protocol name of suite 1 (spec.md section 10.1), 36 ASCII
// bytes.
const noiseName = "Noise_NNpsk0_25519_ChaChaPoly_SHA256"

// zeroKey is what an X25519 result must not be (spec.md section 10.3).
var zeroKey [keyLen]byte

// noiseHS is the handshake object of Noise_NNpsk0: two messages, "-> psk, e"
// and "<- e, ee" (Noise sections 7 and 9). It is written from the Noise
// specification and run against the cacophony vector before Link's handshake
// uses it (spec.md section 10.1). Link sends empty payloads; the object takes
// any so that the vector, which has payloads, can run.
type noiseHS struct {
	sym             noiseSym
	e, epub, re, dh [keyLen]byte
}

// begin starts the handshake: the protocol name, the prologue, and the
// pre-shared key mixed in with MixKeyAndHash (the psk token of message 1, for
// both sides).
func (h *noiseHS) begin(c Crypto, prologue []byte, psk *[keyLen]byte) error {
	h.sym.c = c
	if err := h.sym.start([]byte(noiseName), prologue); err != nil {
		return err
	}
	return h.sym.mixKeyAndHash(psk[:])
}

// writeE is the token e for the side that sends it: a fresh key pair, the
// public value into dst, MixHash and, because the pattern has a psk, MixKey.
func (h *noiseHS) writeE(dst []byte) ([]byte, error) {
	if h.sym.c.KeyPair(&h.e, &h.epub) != nil {
		return dst, errNoiseFault
	}
	dst = append(dst, h.epub[:]...)
	if err := h.sym.mixHash(h.epub[:]); err != nil {
		return dst, err
	}
	return dst, h.sym.mixKey(h.epub[:])
}

// readE is the token e for the side that receives it.
func (h *noiseHS) readE(msg []byte) error {
	if len(msg) < keyLen+tagLen {
		return errNoiseAuth
	}
	copy(h.re[:], msg[:keyLen])
	if err := h.sym.mixHash(h.re[:]); err != nil {
		return err
	}
	return h.sym.mixKey(h.re[:])
}

// ee is the token ee: MixKey(DH(e, re)). A value that the library rejects and
// an all-zero result both fail the handshake as the peer's doing (spec.md
// section 10.3); the zero check is Link's own, because libraries differ.
func (h *noiseHS) ee() error {
	ok, err := h.sym.c.DH(&h.dh, &h.e, &h.re)
	switch {
	case err != nil:
		return errNoiseFault
	case !ok || h.sym.c.Equal(h.dh[:], zeroKey[:]):
		return errNoiseAuth
	}
	err = h.sym.mixKey(h.dh[:])
	h.sym.c.Wipe(h.dh[:])
	return err
}

// write1 appends message 1 (initiator) to dst: e, then the payload encrypted.
func (h *noiseHS) write1(dst, payload []byte) ([]byte, error) {
	dst, err := h.writeE(dst)
	if err != nil {
		return dst, err
	}
	return h.sym.encryptAndHash(dst, payload)
}

// read1 reads message 1 at the responder and appends the payload to dst.
func (h *noiseHS) read1(dst, msg []byte) ([]byte, error) {
	if err := h.readE(msg); err != nil {
		return dst, err
	}
	return h.sym.decryptAndHash(dst, msg[keyLen:])
}

// write2 appends message 2 (responder) to dst: e, ee, the payload encrypted.
func (h *noiseHS) write2(dst, payload []byte) ([]byte, error) {
	dst, err := h.writeE(dst)
	if err != nil {
		return dst, err
	}
	if err = h.ee(); err != nil {
		return dst, err
	}
	return h.sym.encryptAndHash(dst, payload)
}

// read2 reads message 2 at the initiator and appends the payload to dst.
func (h *noiseHS) read2(dst, msg []byte) ([]byte, error) {
	if err := h.readE(msg); err != nil {
		return dst, err
	}
	if err := h.ee(); err != nil {
		return dst, err
	}
	return h.sym.decryptAndHash(dst, msg[keyLen:])
}

// finish is Split: the key of the initiator's packets goes to initiatorKey and
// the key of the responder's packets to responderKey. The state is wiped.
func (h *noiseHS) finish(initiatorKey, responderKey *[keyLen]byte) error {
	err := h.sym.split(initiatorKey, responderKey)
	h.wipe()
	return err
}

// wipe clears every secret of the handshake object.
func (h *noiseHS) wipe() {
	h.sym.wipe()
	h.sym.c.Wipe(h.e[:])
	h.sym.c.Wipe(h.dh[:])
}
