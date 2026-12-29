package updates

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// The sizes of a signed manifest in bytes.
const (
	ManifestSize  = 108
	SignatureSize = 64
)

// magic begins every manifest. It is signed too, so that a signature over another kind of message is never one over a manifest.
const magic = "TPPUMNF1"

// Algorithm is the signature algorithm that a manifest names.
type Algorithm uint8

// The signature algorithms. [Sign] and [Signed.Verify] know Ed25519 alone.
const (
	Ed25519   Algorithm = 1
	ECDSAP256 Algorithm = 2
)

// digestSHA256 is the one digest algorithm of a manifest.
const digestSHA256 = 1

// ErrBadManifest is a body that is not a manifest this version can read.
var ErrBadManifest = errors.New("updates: not a manifest")

// Manifest says what a release is and which devices may take it. It is signed
// as 108 bytes; [Manifest.Encode] writes them.
type Manifest struct {
	Algorithm       Algorithm // 0 is Ed25519
	Target          uint8     // the image index: 0
	ImageSize       uint32
	ImageDigest     [32]byte // SHA-256 of the image
	Version         Version
	MinVersion      Version  // the device must run at least this; zero is no minimum
	SecurityVersion uint32   // a counter that only rises: a device refuses a lower one than it has confirmed
	Hardware        uint32   // bit n: hardware revision n may take the image
	Product         [16]byte // the product id of the device
	Audience        [16]byte // zero: every device of the product; else the audience id of the device
}

// Encode returns the 108 bytes that are signed.
func (m *Manifest) Encode() []byte {
	alg := m.Algorithm
	if alg == 0 {
		alg = Ed25519
	}
	b := make([]byte, 0, ManifestSize)
	b = append(b, magic...)
	b = append(b, 1, digestSHA256, byte(alg), m.Target)
	b = binary.LittleEndian.AppendUint32(b, m.ImageSize)
	b = append(b, m.ImageDigest[:]...)
	b = appendVersion(appendVersion(b, m.Version), m.MinVersion)
	b = binary.LittleEndian.AppendUint32(b, m.SecurityVersion)
	b = binary.LittleEndian.AppendUint32(b, m.Hardware)
	b = append(b, m.Product[:]...)
	b = append(b, m.Audience[:]...)
	return binary.LittleEndian.AppendUint32(b, 0) // flags: none in this layout
}

// DecodeManifest reads the 108 bytes of a manifest. It returns [ErrBadManifest]
// for bytes that no device would take as one.
func DecodeManifest(b []byte) (Manifest, error) {
	if len(b) != ManifestSize {
		return Manifest{}, fmt.Errorf("%w: %d bytes, not %d", ErrBadManifest, len(b), ManifestSize)
	}
	u32 := func(at int) uint32 { return binary.LittleEndian.Uint32(b[at:]) }
	m := Manifest{
		Algorithm: Algorithm(b[10]), Target: b[11], ImageSize: u32(12),
		Version: versionAt(b[48:]), MinVersion: versionAt(b[56:]), SecurityVersion: u32(64), Hardware: u32(68),
	}
	copy(m.ImageDigest[:], b[16:48])
	copy(m.Product[:], b[72:88])
	copy(m.Audience[:], b[88:104])
	switch {
	case !bytes.HasPrefix(b, []byte(magic)):
		return m, fmt.Errorf("%w: wrong first bytes", ErrBadManifest)
	case b[8] != 1:
		return m, fmt.Errorf("%w: layout %d", ErrBadManifest, b[8])
	case b[9] != digestSHA256:
		return m, fmt.Errorf("%w: digest algorithm %d", ErrBadManifest, b[9])
	case u32(104) != 0:
		return m, fmt.Errorf("%w: unknown flags %#x", ErrBadManifest, u32(104))
	case m.ImageSize == 0:
		return m, fmt.Errorf("%w: an image of 0 bytes", ErrBadManifest)
	}
	return m, nil
}

func appendVersion(b []byte, v Version) []byte {
	b = append(b, v.Major, v.Minor)
	return binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint16(b, v.Revision), v.Build)
}

func versionAt(b []byte) Version {
	return Version{Major: b[0], Minor: b[1], Revision: binary.LittleEndian.Uint16(b[2:]), Build: binary.LittleEndian.Uint32(b[4:])}
}
