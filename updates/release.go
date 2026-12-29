package updates

import (
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Signed is a manifest as it travels: the signed bytes, never encoded again, the
// signature, and the id of the key that the device looks up.
type Signed struct {
	Body      []byte // 108 bytes
	KeyID     uint32
	Signature []byte // 64 bytes
}

// The errors of a release that was put together wrongly.
var (
	ErrBadSignature  = errors.New("updates: the signature does not fit the manifest")
	ErrImageMismatch = errors.New("updates: the image is not the one of the manifest")
	ErrAlgorithm     = errors.New("updates: only Ed25519 is supported")
)

// Sign signs m with key, which holds an Ed25519 key: an [ed25519.PrivateKey], or
// the client of a key service. keyID is the number by which devices know the
// public key.
func Sign(m Manifest, keyID uint32, key crypto.Signer) (Signed, error) {
	if _, ok := key.Public().(ed25519.PublicKey); !ok || (m.Algorithm != 0 && m.Algorithm != Ed25519) {
		return Signed{}, ErrAlgorithm
	}
	body := m.Encode()
	if _, err := DecodeManifest(body); err != nil {
		return Signed{}, err
	}
	sig, err := key.Sign(rand.Reader, body, crypto.Hash(0))
	if err != nil {
		return Signed{}, fmt.Errorf("updates: sign: %w", err)
	}
	return Signed{Body: body, KeyID: keyID, Signature: sig}, nil
}

// Verify checks the signature as a device does. A program that has the public
// key finds a wrong release here, before it reaches a device.
func (s Signed) Verify(pub ed25519.PublicKey) error {
	m, err := DecodeManifest(s.Body)
	if err != nil {
		return err
	}
	if m.Algorithm != Ed25519 {
		return ErrAlgorithm
	}
	if len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, s.Body, s.Signature) {
		return ErrBadSignature
	}
	return nil
}

// MarshalBinary writes s as a file of 176 bytes: the key id, little endian, the
// manifest and the signature.
func (s Signed) MarshalBinary() ([]byte, error) {
	if len(s.Body) != ManifestSize || len(s.Signature) != SignatureSize {
		return nil, ErrBadManifest
	}
	b := binary.LittleEndian.AppendUint32(nil, s.KeyID)
	return append(append(b, s.Body...), s.Signature...), nil
}

// UnmarshalBinary reads what MarshalBinary wrote. It does not check the signature.
func (s *Signed) UnmarshalBinary(b []byte) error {
	if len(b) != 4+ManifestSize+SignatureSize {
		return fmt.Errorf("%w: a file of %d bytes", ErrBadManifest, len(b))
	}
	s.KeyID = binary.LittleEndian.Uint32(b)
	s.Body = append([]byte(nil), b[4:4+ManifestSize]...)
	s.Signature = append([]byte(nil), b[4+ManifestSize:]...)
	return nil
}

// Release is an image with its signed manifest, checked against each other.
type Release struct {
	manifest Manifest
	signed   Signed
	image    io.ReaderAt
}

// NewRelease reads the image once and compares its size and digest with the
// manifest: [ErrImageMismatch] when they differ. The image is read again while
// it is sent, so it must stay open and unchanged.
func NewRelease(signed Signed, image io.ReaderAt, size int64) (*Release, error) {
	m, err := DecodeManifest(signed.Body)
	if err != nil {
		return nil, err
	}
	if size != int64(m.ImageSize) {
		return nil, fmt.Errorf("%w: %d bytes, not %d", ErrImageMismatch, size, m.ImageSize)
	}
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(image, 0, size)); err != nil {
		return nil, fmt.Errorf("updates: read the image: %w", err)
	}
	if [32]byte(h.Sum(nil)) != m.ImageDigest {
		return nil, fmt.Errorf("%w: another digest", ErrImageMismatch)
	}
	return &Release{manifest: m, signed: signed, image: image}, nil
}

// Manifest returns the manifest of the release.
func (r *Release) Manifest() Manifest { return r.manifest }

// Digest returns the size and the SHA-256 of an image, for its Manifest.
func Digest(image io.Reader) (size uint32, digest [32]byte, err error) {
	h := sha256.New()
	n, err := io.Copy(h, image)
	if err != nil {
		return 0, digest, fmt.Errorf("updates: read the image: %w", err)
	}
	if n <= 0 || n > int64(^uint32(0)) {
		return 0, digest, fmt.Errorf("updates: an image of %d bytes", n)
	}
	return uint32(n), [32]byte(h.Sum(nil)), nil
}

// NewAttemptID draws a random attempt id, never 0.
func NewAttemptID() uint32 {
	var b [4]byte
	for {
		_, _ = rand.Read(b[:]) // it never fails: it ends the program instead
		if id := binary.LittleEndian.Uint32(b[:]); id != 0 {
			return id
		}
	}
}
