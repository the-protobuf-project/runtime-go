package peer

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/core"
	linkcrypto "github.com/the-protobuf-project/runtime-go/link/crypto"
)

// secOptions are the options of a protected peer (interop.md section 10.1).
type secOptions struct {
	key   *[32]byte // nil: the peer is not protected
	keyID uint8
}

// parseLockstep reads the command line of the lockstep profile: --key HEX64,
// --key-id N and --wrong-key, in any order, the last of a repeated option
// counting. Anything else is an error, and so is a protected peer in a build whose
// provider does not pass its self-test (interop.md section 10.2).
func parseLockstep(args []string) (secOptions, error) {
	var o secOptions
	var hexKey string
	wrong, haveKey := false, false
	for rest := args; len(rest) > 0; {
		a := rest[0]
		rest = rest[1:]
		if a == "--wrong-key" {
			wrong = true
			continue
		}
		if a != "--key" && a != "--key-id" {
			return o, fmt.Errorf("unknown argument '%s'", shown(a))
		}
		if len(rest) == 0 {
			return o, fmt.Errorf("%s needs a value", a)
		}
		v := rest[0]
		rest = rest[1:]
		if a == "--key" {
			hexKey, haveKey = v, true
			continue
		}
		n, err := strconv.ParseUint(v, 10, 8)
		if err != nil {
			return o, fmt.Errorf("--key-id is not a number from 0 to 255: '%s'", shown(v))
		}
		o.keyID = uint8(n)
	}
	if wrong && !haveKey {
		return o, errors.New("--wrong-key needs --key")
	}
	if !haveKey {
		return o, nil
	}
	b, err := decodeKey(hexKey)
	if err != nil {
		return o, err
	}
	if wrong {
		b[0] ^= 0x01
	}
	o.key = &b
	return o, nil
}

// decodeKey reads exactly 64 hex digits, either case.
func decodeKey(s string) ([32]byte, error) {
	var k [32]byte
	if len(s) != 64 {
		return k, errors.New("--key is not 64 hex digits")
	}
	for i := range k {
		hi, lo := hexDigit(s[2*i]), hexDigit(s[2*i+1])
		if hi < 0 || lo < 0 {
			return k, errors.New("--key is not 64 hex digits")
		}
		k[i] = byte(hi<<4 | lo)
	}
	return k, nil
}

func hexDigit(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// security makes the configuration of the link: the provider of link/crypto and a
// lookup with one entry, the key of --key-id. The peer has a key (o.key is set).
func (o secOptions) security() (*core.Security, error) {
	p, err := linkcrypto.New()
	if err != nil {
		return nil, fmt.Errorf("--key: no crypto provider: %w", err)
	}
	key, id := *o.key, o.keyID
	return &core.Security{Crypto: p, KeyID: id, Keys: func(want uint8, out *[32]byte) bool {
		if want != id {
			return false
		}
		*out = key
		return true
	}}, nil
}
