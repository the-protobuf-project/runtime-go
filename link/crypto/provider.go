package crypto

import (
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"runtime"

	"golang.org/x/crypto/chacha20poly1305"
)

// Provider is the standard-library provider of the crypto interface of the
// core. It holds no state; the zero value works, but [New] checks every
// primitive once and refuses a platform that lacks one.
type Provider struct{}

// ErrUnavailable is returned by [New] when a primitive does not work on this
// platform. Security must then not be enabled: Link never falls back.
var ErrUnavailable = errors.New("link/crypto: a primitive is not available")

// New returns the provider after one operation of each primitive: the random
// source, X25519, SHA-256, HMAC-SHA-256 and ChaCha20-Poly1305. The error wraps
// [ErrUnavailable] and names the primitive.
func New() (*Provider, error) {
	p := &Provider{}
	var priv, pub, out [32]byte
	var nonce [12]byte
	steps := []struct {
		name string
		run  func() error
	}{
		{"random source and X25519 key pair", func() error { return p.KeyPair(&priv, &pub) }},
		{"X25519", func() error { _, err := p.DH(&out, &priv, &pub); return err }},
		{"SHA-256", func() error { return p.SHA256(&out, []byte("a"), []byte("b")) }},
		{"HMAC-SHA-256", func() error { return p.HMAC(&out, priv[:], pub[:], nil) }},
		{"ChaCha20-Poly1305", func() error {
			sealed, err := p.Seal(nil, &priv, &nonce, nil, []byte("x"))
			if err != nil {
				return err
			}
			got, ok, err := p.Open(nil, &priv, &nonce, nil, sealed)
			if err == nil && (!ok || string(got) != "x") {
				err = errors.New("round trip failed")
			}
			return err
		}},
	}
	for _, s := range steps {
		if err := s.run(); err != nil {
			return nil, fmt.Errorf("%w: %s: %w", ErrUnavailable, s.name, err)
		}
	}
	p.Wipe(priv[:])
	return p, nil
}

// KeyPair draws a private X25519 key from crypto/rand and writes it and its public value.
func (Provider) KeyPair(priv, pub *[32]byte) error {
	k, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	copy(priv[:], k.Bytes())
	copy(pub[:], k.PublicKey().Bytes())
	return nil
}

// DH writes the X25519 shared value of priv and pub into out. ok is false when
// crypto/ecdh rejects pub (a point of low order gives an all-zero result).
func (Provider) DH(out, priv, pub *[32]byte) (ok bool, err error) {
	curve := ecdh.X25519()
	k, err := curve.NewPrivateKey(priv[:])
	if err != nil {
		return false, err
	}
	peer, perr := curve.NewPublicKey(pub[:])
	if perr != nil {
		return false, nil //nolint:nilerr // a rejected point is the false of ok, not a fault
	}
	shared, derr := k.ECDH(peer)
	if derr != nil {
		return false, nil //nolint:nilerr // crypto/ecdh rejects a point of low order
	}
	copy(out[:], shared)
	return true, nil
}

// SHA256 writes SHA-256 of a followed by b into out; out may alias a or b.
func (Provider) SHA256(out *[32]byte, a, b []byte) error {
	h := sha256.New()
	h.Write(a)
	h.Write(b)
	var sum [32]byte
	h.Sum(sum[:0])
	*out = sum
	return nil
}

// HMAC writes HMAC-SHA-256 under key of a followed by b into out; out may alias an input.
func (Provider) HMAC(out *[32]byte, key, a, b []byte) error {
	m := hmac.New(sha256.New, key)
	m.Write(a)
	m.Write(b)
	var sum [32]byte
	m.Sum(sum[:0])
	*out = sum
	return nil
}

func aead(key *[32]byte) (cipherAEAD, error) { return chacha20poly1305.New(key[:]) }

// Seal appends the ChaCha20-Poly1305 ciphertext and tag of plain to dst.
func (Provider) Seal(dst []byte, key *[32]byte, nonce *[12]byte, aad, plain []byte) ([]byte, error) {
	a, err := aead(key)
	if err != nil {
		return dst, err
	}
	return a.Seal(dst, nonce[:], plain, aad), nil
}

// Open verifies and decrypts sealed and appends the plaintext to dst; ok is
// false when the tag does not verify.
func (Provider) Open(dst []byte, key *[32]byte, nonce *[12]byte, aad, sealed []byte) ([]byte, bool, error) {
	a, err := aead(key)
	if err != nil {
		return dst, false, err
	}
	out, oerr := a.Open(dst, nonce[:], sealed, aad)
	if oerr != nil {
		return dst, false, nil //nolint:nilerr // a failed tag is the false of ok, not a fault
	}
	return out, true, nil
}

// Equal compares a and b in constant time.
func (Provider) Equal(a, b []byte) bool { return subtle.ConstantTimeCompare(a, b) == 1 }

// Wipe overwrites b with zeros.
func (Provider) Wipe(b []byte) {
	clear(b)
	runtime.KeepAlive(b)
}

// cipherAEAD is the part of cipher.AEAD that the provider uses.
type cipherAEAD interface {
	Seal(dst, nonce, plaintext, additionalData []byte) []byte
	Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error)
}
