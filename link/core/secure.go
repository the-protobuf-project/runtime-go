package core

// Crypto is the interface to the cryptographic primitives that Link uses in a
// protected session (spec.md section 10). Link writes none of them: the
// application supplies an implementation, for example the package
// link/crypto, which is built on the standard library and
// golang.org/x/crypto/chacha20poly1305. The core imports no crypto package.
//
// An error returned by a method is a fault of the platform or of the library
// (for example the random source gave no bytes). It is neither a failed tag
// nor a rejected X25519 value: those are the false of ok. The core never falls
// back to an unprotected session because of a fault (spec.md section 10.3).
//
// Implementations must not keep a reference to a slice or an array after the
// call returns, and must be safe to call from the one goroutine that owns the
// core. Link needs an independent review before a product relies on it
// (spec.md section 10).
type Crypto interface {
	// KeyPair draws a fresh X25519 private key from the platform's
	// cryptographic random source and writes it and its public value. It is
	// the only place where randomness enters; a test harness returns fixed
	// pairs through it.
	KeyPair(priv, pub *[32]byte) error
	// DH computes the X25519 shared value of priv and pub into out. ok is
	// false when the library rejects pub (RFC 7748); the core also checks the
	// result for 32 zero bytes itself, because libraries differ.
	DH(out, priv, pub *[32]byte) (ok bool, err error)
	// SHA256 writes SHA-256 of a followed by b into out. out may be the array
	// that a or b is a slice of.
	SHA256(out *[32]byte, a, b []byte) error
	// HMAC writes HMAC-SHA-256 under key (any length) of a followed by b into
	// out. out may be the array that key, a or b is a slice of.
	HMAC(out *[32]byte, key, a, b []byte) error
	// Seal encrypts and authenticates plain with ChaCha20-Poly1305 (RFC 8439)
	// and appends the ciphertext and the 16-byte tag to dst, as
	// cipher.AEAD.Seal does; dst[:0] may share plain exactly.
	Seal(dst []byte, key *[32]byte, nonce *[12]byte, aad, plain []byte) ([]byte, error)
	// Open verifies and decrypts sealed (ciphertext, then tag) and appends the
	// plaintext to dst. ok is false when the tag does not verify.
	Open(dst []byte, key *[32]byte, nonce *[12]byte, aad, sealed []byte) (plain []byte, ok bool, err error)
	// Equal compares a and b in constant time.
	Equal(a, b []byte) bool
	// Wipe overwrites b with zeros in a way the compiler cannot remove.
	Wipe(b []byte)
}

// KeyLookup finds the 32-byte pre-shared key of a key_id (spec.md section
// 10.4): it writes the key into key and says whether there is one. It is
// called only while a handshake runs, and must not call into the link. The
// core wipes its copy after use.
type KeyLookup func(keyID uint8, key *[32]byte) bool

// Security is the security configuration of one link (spec.md section 10.2).
// A link whose Config has a non-nil Security is a required side: it never
// opens a plain session. A link without it is an off side and behaves in every
// byte as a build without security. There is no mode in between.
type Security struct {
	// Crypto supplies the primitives; it must outlive the link.
	Crypto Crypto
	// KeyID names the key of this side's own handshakes (it is the key_id of
	// the SECURE message that this side sends when it is the initiator).
	KeyID uint8
	// Keys finds the key of a key_id; the application owns the keys.
	Keys KeyLookup
}
