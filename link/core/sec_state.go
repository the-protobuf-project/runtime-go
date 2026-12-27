package core

import "encoding/binary"

// The sizes of spec.md section 10.
const (
	secSuite     = 1                   // the only suite of this version
	secMsgLen    = 2 + keyLen + tagLen // a SECURE message of suite 1: suite, key_id, e, tag
	sealOverhead = 21                  // control, counter, tag
	minSealedLen = sealOverhead + 3    // the smallest inner packet is a final ACK
	minProtected = 20 + sealOverhead   // the unit floor of a protected session
	helloFixed   = 9                   // HELLO bytes 1 and 10 to 17
	prologueLen  = 36
	ctrLast      = 0xFFFFFFFF // never used as a counter
)

// secState is the security state of one link (spec.md sections 3.7, 8.1, 10).
// For an off side (required false) nothing in it is ever used. It holds the
// two cipher keys, the counters, the replay window and, during the handshake,
// the Noise object; everything is wiped through [Crypto.Wipe] when the session
// ends. Go gives no guarantee that no copy of a secret remains (the garbage
// collector and the stack are not under the program's control): the wipes are
// best effort.
type secState struct {
	cfg      *Security
	required bool

	initiator           bool
	ownFixed, peerFixed [helloFixed]byte
	peerSecure          bool

	suite, keyID uint8 // of message 1: sent by the initiator, received by the responder
	taken        bool  // the first packet of the own message 1 was taken
	keyed        bool  // both keys are held (spec.md section 8.1)
	refused      bool  // secure_refused
	noStart      int   // the status a side that did not start answers with, 0 for none
	reported     bool  // SECURITY_REFUSED was reported in this session
	ownAcked     bool  // the own SECURE message has final ACK OK
	setupQueued  bool  // the own SETUP was queued
	keepSend     bool  // a local close keeps the send key for the CLOSE
	ackPlain     bool  // the ACK being taken is plain

	haveSend         bool
	sendKey, recvKey [keyLen]byte
	sendCtr          uint32
	win              replayWindow
	hs               noiseHS

	openBuf, sealBuf []byte
}

func (s *secState) init(cfg *Security, maxPacket int) {
	s.cfg, s.required = cfg, cfg != nil
	if s.required {
		s.openBuf = make([]byte, 0, maxPacket)
		s.hs.sym.c = cfg.Crypto
	}
}

// wipeKeys clears the cipher keys and the handshake object.
func (s *secState) wipeKeys() {
	if !s.required {
		return
	}
	c := s.cfg.Crypto
	c.Wipe(s.sendKey[:])
	c.Wipe(s.recvKey[:])
	s.hs.wipe()
	s.haveSend, s.keyed = false, false
	s.win.clear()
}

// reset is the session-lost procedure of spec.md section 8.7 for the security
// state: the keys, the counters, the replay window, the handshake and every
// flag. A local close keeps the send key until its CLOSE is taken.
func (s *secState) reset() {
	if !s.required {
		return
	}
	send, ctr := s.sendKey, s.sendCtr
	keep := s.keepSend && s.keyed
	s.wipeKeys()
	*s = secState{cfg: s.cfg, required: true, openBuf: s.openBuf, sealBuf: s.sealBuf, hs: noiseHS{sym: noiseSym{c: s.cfg.Crypto}}}
	if keep {
		s.sendKey, s.sendCtr, s.haveSend = send, ctr, true
	}
	s.cfg.Crypto.Wipe(send[:])
}

// dropClose discards the key that a queued CLOSE would have used.
func (s *secState) dropClose() {
	if s.required && !s.keyed && s.haveSend {
		s.cfg.Crypto.Wipe(s.sendKey[:])
		s.haveSend = false
	}
}

// nonceOf is the 96-bit nonce of a counter (spec.md section 3.7).
func nonceOf(ctr uint32) *[12]byte { return nonce(uint64(ctr)) }

// ctrBytes appends the counter, little-endian.
func ctrBytes(dst []byte, ctr uint32) []byte { return binary.LittleEndian.AppendUint32(dst, ctr) }
