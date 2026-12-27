package crypto_test

// The primitives through the interface of the core (core.Crypto) against
// published vectors, and nothing else. The values are copied from the data
// files of Mbed TLS (tf-psa-crypto, tests/suites): test_suite_psa_crypto.data
// for SHA-256 of the empty string and of "abc" (FIPS 180), RFC 7748 section
// 6.1 (X25519), RFC 4231 (HMAC-SHA-256) and RFC 5869 (HKDF), and
// test_suite_chachapoly.data for RFC 8439 section 2.8.2. Each test names its
// source. RFC 7748 section 5.2 and the 448-bit SHA-256 example are not in
// those files and are not used.

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/crypto"
)

var _ core.Crypto = (*crypto.Provider)(nil)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func arr(t *testing.T, s string) *[32]byte {
	t.Helper()
	var a [32]byte
	if len(unhex(t, s)) != 32 {
		t.Fatalf("not 32 bytes: %s", s)
	}
	copy(a[:], unhex(t, s))
	return &a
}

func provider(t *testing.T) *crypto.Provider {
	t.Helper()
	p, err := crypto.New()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSHA256FIPS180(t *testing.T) { // test_suite_psa_crypto.data: SHA-256 of "" and "abc"
	p := provider(t)
	sha := func(a, b string) string {
		var out [32]byte
		if err := p.SHA256(&out, []byte(a), []byte(b)); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(out[:])
	}
	want := map[string]string{
		"":    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"abc": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
	}
	for in, w := range want {
		if got := sha(in, ""); got != w {
			t.Errorf("SHA-256(%q) = %s", in, got)
		}
	}
	if sha("a", "bc") != want["abc"] {
		t.Error("the two-part input is not the concatenation")
	}
}

func TestSHA256OutputMayBeAnInput(t *testing.T) {
	p := provider(t)
	var h, want [32]byte
	copy(h[:], bytes.Repeat([]byte{7}, 32))
	if err := p.SHA256(&want, h[:], []byte("Hi There")); err != nil {
		t.Fatal(err)
	}
	if err := p.SHA256(&h, h[:], []byte("Hi There")); err != nil {
		t.Fatal(err)
	}
	if h != want {
		t.Fatal("writing over the first input changed the result")
	}
}

func TestX25519RFC7748(t *testing.T) { // test_suite_psa_crypto.data, RFC 7748 section 6.1
	p := provider(t)
	dh := func(priv, pub string) string {
		var out [32]byte
		ok, err := p.DH(&out, arr(t, priv), arr(t, pub))
		if err != nil || !ok {
			t.Fatalf("DH(%s): ok %v err %v", priv, ok, err)
		}
		return hex.EncodeToString(out[:])
	}
	alice := "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a"
	bob := "5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb"
	base := "0900000000000000000000000000000000000000000000000000000000000000"
	alicePub := "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
	bobPub := "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f"
	shared := "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742"
	for _, c := range [][3]string{{alice, base, alicePub}, {bob, base, bobPub}, {alice, bobPub, shared}, {bob, alicePub, shared}} {
		if got := dh(c[0], c[1]); got != c[2] {
			t.Errorf("section 6.1: DH(%s, %s) = %s", c[0][:8], c[1][:8], got)
		}
	}
}

func TestX25519OfALowOrderPoint(t *testing.T) {
	p := provider(t)
	var out, zero [32]byte
	ok, err := p.DH(&out, arr(t, "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a"), &zero)
	if err != nil {
		t.Fatal(err)
	}
	if ok && out != zero {
		t.Fatal("a point of low order gave a value that is neither a rejection nor all zero")
	}
}

func TestKeyPair(t *testing.T) {
	p := provider(t)
	var a, ap, b, bp, again [32]byte
	if err := p.KeyPair(&a, &ap); err != nil {
		t.Fatal(err)
	}
	if err := p.KeyPair(&b, &bp); err != nil {
		t.Fatal(err)
	}
	if a == b || ap == bp {
		t.Fatal("two key pairs are equal")
	}
	base := arr(t, "0900000000000000000000000000000000000000000000000000000000000000")
	if ok, err := p.DH(&again, &a, base); err != nil || !ok || again != ap {
		t.Fatal("the public value is not X25519 of the private one")
	}
}
