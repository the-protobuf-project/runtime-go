// Package crypto is the provider of the primitives that Link's protected
// sessions need (spec.md section 10.1), written over the standard library
// (crypto/ecdh, crypto/sha256, crypto/hmac, crypto/subtle, crypto/rand) and
// golang.org/x/crypto/chacha20poly1305. It writes no cryptography of its own.
//
// [Provider] has the methods of the interface core.Crypto and satisfies it by
// shape: this package does not import core, so a test of core can use it. It is
// the only place of the module that names a crypto package.
//
// Link's design needs an independent review before a product relies on it
// (spec.md section 10); nothing here is called secure.
package crypto
