package core

import (
	"fmt"
	"testing"

	linkcrypto "github.com/the-protobuf-project/runtime-go/link/crypto"
)

// baseCrypto returns the provider of link/crypto, the only provider of the
// module. The core imports no crypto package, so its tests take the library
// through this one.
func baseCrypto(tb testing.TB) Crypto {
	tb.Helper()
	p, err := linkcrypto.New()
	if err != nil {
		tb.Fatal(err)
	}
	return p
}

// x25519Base is the base point of X25519: the public value of a private key
// is DH(key, base).
var x25519Base = [keyLen]byte{9}

// fixedCrypto is a Crypto whose key pairs come from a queue of private keys,
// as the ephemeral steps of the vector files and the cacophony vector need
// (spec.md section 10.4). The public value is computed through the wrapped
// interface. Every method can be made to fail: failAt counts the calls of all
// methods and the call with that number returns a fault.
type fixedCrypto struct {
	Crypto
	real   Crypto // computes the public values; Crypto when nil
	keys   [][keyLen]byte
	random bool     // an empty queue draws from the wrapped interface
	pairs  int      // key pairs asked for
	calls  int      // calls of any method
	failAt int      // the call that fails; 0 for none
	failed bool     // the failure was made
	onFail func()   // called when the failure is made
	trace  []string // the method of every call
	err    error    // the first problem of the queue
}

var errInjected = fmt.Errorf("a fault made by the test")

func (f *fixedCrypto) fail(name string) bool {
	f.calls++
	f.trace = append(f.trace, name)
	if f.calls == f.failAt {
		f.failed = true
		if f.onFail != nil {
			f.onFail()
		}
	}
	return f.calls == f.failAt
}

func (f *fixedCrypto) KeyPair(priv, pub *[keyLen]byte) error {
	if f.fail("KeyPair") {
		return errInjected
	}
	f.pairs++
	if len(f.keys) == 0 && f.random {
		return f.Crypto.KeyPair(priv, pub)
	}
	if len(f.keys) == 0 {
		f.err = fmt.Errorf("the queue of ephemeral keys is empty")
		return f.err
	}
	*priv, f.keys = f.keys[0], f.keys[1:]
	real := f.real
	if real == nil {
		real = f.Crypto
	}
	_, err := real.DH(pub, priv, &x25519Base)
	return err
}

func (f *fixedCrypto) DH(out, priv, pub *[keyLen]byte) (bool, error) {
	if f.fail("DH") {
		return false, errInjected
	}
	return f.Crypto.DH(out, priv, pub)
}

func (f *fixedCrypto) SHA256(out *[keyLen]byte, a, b []byte) error {
	if f.fail("SHA256") {
		return errInjected
	}
	return f.Crypto.SHA256(out, a, b)
}

func (f *fixedCrypto) HMAC(out *[keyLen]byte, key, a, b []byte) error {
	if f.fail("HMAC") {
		return errInjected
	}
	return f.Crypto.HMAC(out, key, a, b)
}

func (f *fixedCrypto) Seal(dst []byte, key *[keyLen]byte, n *[12]byte, aad, plain []byte) ([]byte, error) {
	if f.fail("Seal") {
		return dst, errInjected
	}
	return f.Crypto.Seal(dst, key, n, aad, plain)
}

func (f *fixedCrypto) Open(dst []byte, key *[keyLen]byte, n *[12]byte, aad, sealed []byte) ([]byte, bool, error) {
	if f.fail("Open") {
		return dst, false, errInjected
	}
	return f.Crypto.Open(dst, key, n, aad, sealed)
}
