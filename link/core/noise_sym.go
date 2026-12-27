package core

import (
	"encoding/binary"
	"errors"
)

// The two results of the Noise object besides success. A fault of the crypto
// interface is neither a bad peer nor a wrong key (spec.md section 10.3); a
// failed tag, a rejected X25519 value and an all-zero X25519 result are all
// the peer's doing and are answered AUTH.
var (
	errNoiseFault = errors.New("link/core: the crypto interface failed")
	errNoiseAuth  = errors.New("link/core: the handshake message did not verify")
)

const (
	hashLen = 32 // SHA-256
	tagLen  = 16 // the tag of ChaCha20-Poly1305
	keyLen  = 32
)

// noiseSym is the SymmetricState and the CipherState of the Noise Protocol
// Framework, revision 34 (sections 5.1 and 5.2), for the suite of spec.md
// section 10.1: SHA-256 and ChaCha20-Poly1305. It writes no cryptography: every
// primitive is a call of the [Crypto] interface. The temporaries of the HKDF
// live in the struct, not on the stack, so that [noiseSym.wipe] reaches them.
type noiseSym struct {
	c         Crypto
	h, ck, k  [keyLen]byte
	hasKey    bool
	n         uint64
	t, o1, o2 [keyLen]byte // HKDF: the temporary key and two outputs
	o3        [keyLen]byte
}

// nonce is the 96-bit nonce of Noise section 12.3: 4 zero bytes, then n as 64
// bits little-endian.
func nonce(n uint64) *[12]byte {
	var b [12]byte
	binary.LittleEndian.PutUint64(b[4:], n)
	return &b
}

// start sets up the state: h is SHA-256 of the protocol name (more than 32
// bytes, so it is hashed, not padded), ck = h, then MixHash(prologue).
func (s *noiseSym) start(name, prologue []byte) error {
	s.hasKey, s.n = false, 0
	if s.c.SHA256(&s.h, name, nil) != nil {
		return errNoiseFault
	}
	s.ck = s.h
	return s.mixHash(prologue)
}

// mixHash is MixHash: h = SHA-256(h || data).
func (s *noiseSym) mixHash(data []byte) error {
	if s.c.SHA256(&s.h, s.h[:], data) != nil {
		return errNoiseFault
	}
	return nil
}

// hkdf is the HKDF of Noise section 4.3 with the chaining key as the salt: it
// leaves two or three outputs in o1, o2 and o3.
func (s *noiseSym) hkdf(ikm []byte, outputs int) error {
	c := s.c
	if c.HMAC(&s.t, s.ck[:], ikm, nil) != nil || c.HMAC(&s.o1, s.t[:], []byte{1}, nil) != nil ||
		c.HMAC(&s.o2, s.t[:], s.o1[:], []byte{2}) != nil {
		return errNoiseFault
	}
	if outputs == 3 && c.HMAC(&s.o3, s.t[:], s.o2[:], []byte{3}) != nil {
		return errNoiseFault
	}
	return nil
}

// mixKey is MixKey: ck and k from the input, n = 0.
func (s *noiseSym) mixKey(ikm []byte) error {
	if err := s.hkdf(ikm, 2); err != nil {
		return err
	}
	s.ck, s.k, s.hasKey, s.n = s.o1, s.o2, true, 0
	return nil
}

// mixKeyAndHash is MixKeyAndHash, which a pre-shared key needs (Noise section 9).
func (s *noiseSym) mixKeyAndHash(ikm []byte) error {
	if err := s.hkdf(ikm, 3); err != nil {
		return err
	}
	s.ck = s.o1
	if err := s.mixHash(s.o2[:]); err != nil {
		return err
	}
	s.k, s.hasKey, s.n = s.o3, true, 0
	return nil
}

// encryptAndHash is EncryptAndHash: it appends the ciphertext of plain, with
// the hash as associated data, to dst and mixes it into the hash. Without a key
// the ciphertext is the plaintext.
func (s *noiseSym) encryptAndHash(dst, plain []byte) ([]byte, error) {
	at := len(dst)
	if !s.hasKey {
		dst = append(dst, plain...)
	} else {
		var err error
		if dst, err = s.c.Seal(dst, &s.k, nonce(s.n), s.h[:], plain); err != nil {
			return dst[:at], errNoiseFault
		}
		s.n++
	}
	return dst, s.mixHash(dst[at:])
}

// decryptAndHash is DecryptAndHash: it appends the plaintext of ct to dst; a
// failed tag is [errNoiseAuth]. The ciphertext is mixed into the hash only
// when it verified.
func (s *noiseSym) decryptAndHash(dst, ct []byte) ([]byte, error) {
	if s.hasKey {
		out, ok, err := s.c.Open(dst, &s.k, nonce(s.n), s.h[:], ct)
		switch {
		case err != nil:
			return dst, errNoiseFault
		case !ok:
			return dst, errNoiseAuth
		}
		dst = out
		s.n++
	} else {
		dst = append(dst, ct...)
	}
	return dst, s.mixHash(ct)
}

// split is Split: HKDF(ck, empty, 2). The first key is for the initiator's
// packets, the second for the responder's (spec.md section 10.3).
func (s *noiseSym) split(k1, k2 *[keyLen]byte) error {
	if err := s.hkdf(nil, 2); err != nil {
		return err
	}
	*k1, *k2 = s.o1, s.o2
	return nil
}

// wipe clears every secret of the state through the interface.
func (s *noiseSym) wipe() {
	for _, b := range [][]byte{s.h[:], s.ck[:], s.k[:], s.t[:], s.o1[:], s.o2[:], s.o3[:]} {
		s.c.Wipe(b)
	}
	s.hasKey, s.n = false, 0
}
