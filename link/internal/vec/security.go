package vec

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/core"
	linkcrypto "github.com/the-protobuf-project/runtime-go/link/crypto"
	"github.com/the-protobuf-project/runtime-go/link/internal/sechook"
)

var (
	providerOnce sync.Once
	provider     core.Crypto
	providerErr  error
)

// theProvider is the provider of link/crypto, made once.
func theProvider() (core.Crypto, error) {
	providerOnce.Do(func() {
		var p *linkcrypto.Provider
		if p, providerErr = linkcrypto.New(); providerErr == nil {
			provider = p
		}
	})
	return provider, providerErr
}

// secKeys reads the link keys key_id=N and keys=ID:KEY,... (vectors.md,
// "Protected sessions"): ID is decimal 0 to 255, KEY is 64 hex digits.
func (k linkKeys) secKeys(s *LinkSpec) error {
	if v, ok := k["key_id"]; ok {
		n, err := num(v)
		if err != nil || n > 255 {
			return fmt.Errorf("key_id: not 0 to 255: %q", v)
		}
		s.KeyID = uint8(n)
		delete(k, "key_id")
	}
	if v, ok := k["keys"]; ok {
		s.Keys = map[uint8][32]byte{}
		for _, e := range strings.Split(v, ",") {
			id, hexKey, ok := strings.Cut(e, ":")
			n, err := num(id)
			key, kerr := hexBytes(strings.ToUpper(hexKey))
			if !ok || err != nil || n > 255 || kerr != nil || len(key) != 32 {
				return fmt.Errorf("keys: expected ID:KEY with 64 hex digits, found %q", e)
			}
			s.Keys[uint8(n)] = [32]byte(key)
		}
		delete(k, "keys")
	}
	return nil
}

// ephCrypto is the crypto interface of a case: the provider, with the key pairs
// taken from the queue of the step ephemeral (spec.md section 10.4). The public
// value of a private key is X25519 of the base point.
type ephCrypto struct {
	core.Crypto
	x *runCtx
}

var errNoEphemeral = errors.New("the queue of ephemeral keys is empty")

// KeyPair returns the next ephemeral key; an empty queue fails the case.
func (e *ephCrypto) KeyPair(priv, pub *[32]byte) error {
	if len(e.x.eph) == 0 {
		e.x.cbFail("%v when the core asked for a key pair", errNoEphemeral)
		return errNoEphemeral
	}
	*priv, e.x.eph = e.x.eph[0], e.x.eph[1:]
	base := [32]byte{9}
	_, err := e.DH(pub, priv, &base)
	return err
}

// security builds the security configuration of a case.
func (x *runCtx) security(l *LinkSpec) (*core.Security, error) {
	p, err := theProvider()
	if err != nil {
		return nil, err
	}
	keys := l.Keys
	return &core.Security{Crypto: &ephCrypto{Crypto: p, x: x}, KeyID: l.KeyID,
		Keys: func(id uint8, key *[32]byte) bool {
			k, ok := keys[id]
			*key = k
			return ok
		}}, nil
}

// stepEphemeral builds: ephemeral KEY (64 hex digits). It only sets.
func stepEphemeral(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	b, err := hexBytes(s)
	if err == nil && len(b) != 32 {
		err = fmt.Errorf("not 64 hex digits: %q", s)
	}
	return false, func(x *runCtx) error {
		x.eph = append(x.eph, [32]byte(b))
		return nil
	}, err
}

// stepSendCounter builds: send_counter HEX8. The next SEALED packet the keyed
// side builds takes this counter; it goes through internal/sechook, which a
// product cannot import.
func stepSendCounter(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	n, err := hex32(s)
	return false, func(x *runCtx) error {
		if sechook.SetSendCounter == nil || !sechook.SetSendCounter(x.c, n) {
			return x.fail("send_counter: the side is not keyed")
		}
		return nil
	}, err
}
