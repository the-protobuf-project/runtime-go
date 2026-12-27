package core

// The Noise object alone, against the one entry of the cacophony project for
// Noise_NNpsk0_25519_ChaChaPoly_SHA256 (testdata/vectors/noise, data of another
// project, never edited): both handshake messages byte for byte, the handshake
// hash and four transport messages. It runs before any Link code uses the
// object (spec.md section 10.1).

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type noiseEntry struct {
	Protocol     string   `json:"protocol_name"`
	InitPrologue string   `json:"init_prologue"`
	InitPSKs     []string `json:"init_psks"`
	InitEph      string   `json:"init_ephemeral"`
	RespPrologue string   `json:"resp_prologue"`
	RespPSKs     []string `json:"resp_psks"`
	RespEph      string   `json:"resp_ephemeral"`
	Hash         string   `json:"handshake_hash"`
	Messages     []struct {
		Payload    string `json:"payload"`
		Ciphertext string `json:"ciphertext"`
	} `json:"messages"`
}

func unhex(tb testing.TB, s string) []byte {
	tb.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		tb.Fatal(err)
	}
	return b
}

func key32(tb testing.TB, s string) [keyLen]byte {
	tb.Helper()
	var k [keyLen]byte
	if b := unhex(tb, s); len(b) != keyLen {
		tb.Fatalf("not 32 bytes: %s", s)
	} else {
		copy(k[:], b)
	}
	return k
}

// loadNoise reads the entry after checking the file against its SHA256SUMS.
func loadNoise(tb testing.TB) noiseEntry {
	tb.Helper()
	dir := filepath.Join("..", "testdata", "vectors", "noise")
	name := "cacophony-NNpsk0_25519_ChaChaPoly_SHA256.json"
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		tb.Fatal(err)
	}
	sums, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		tb.Fatal(err)
	}
	var sum [keyLen]byte
	if err := baseCrypto(tb).SHA256(&sum, data, nil); err != nil {
		tb.Fatal(err)
	}
	if want := hex.EncodeToString(sum[:]) + "  " + name; strings.TrimSpace(string(sums)) != want {
		tb.Fatalf("the file differs from SHA256SUMS: %s", want)
	}
	var file struct{ Vectors []noiseEntry }
	if err := json.Unmarshal(data, &file); err != nil || len(file.Vectors) != 1 {
		tb.Fatalf("the file holds %d entries: %v", len(file.Vectors), err)
	}
	return file.Vectors[0]
}

func TestNoiseCacophony(t *testing.T) {
	e := loadNoise(t)
	if e.Protocol != noiseName || len(e.InitPSKs) != 1 || len(e.RespPSKs) != 1 || len(e.Messages) != 6 {
		t.Fatalf("not the entry of %s", noiseName)
	}
	base := baseCrypto(t)
	ci := &fixedCrypto{Crypto: base, keys: [][keyLen]byte{key32(t, e.InitEph)}}
	cr := &fixedCrypto{Crypto: base, keys: [][keyLen]byte{key32(t, e.RespEph)}}
	var hi, hr noiseHS
	pskI, pskR := key32(t, e.InitPSKs[0]), key32(t, e.RespPSKs[0])
	if err := hi.begin(ci, unhex(t, e.InitPrologue), &pskI); err != nil {
		t.Fatal(err)
	}
	if err := hr.begin(cr, unhex(t, e.RespPrologue), &pskR); err != nil {
		t.Fatal(err)
	}
	m := e.Messages
	msg1, err := hi.write1(nil, unhex(t, m[0].Payload))
	if err != nil || !bytes.Equal(msg1, unhex(t, m[0].Ciphertext)) {
		t.Fatalf("message 1: %v\n got %x\nwant %s", err, msg1, m[0].Ciphertext)
	}
	if p, err := hr.read1(nil, msg1); err != nil || !bytes.Equal(p, unhex(t, m[0].Payload)) {
		t.Fatalf("message 1 read: %v %x", err, p)
	}
	msg2, err := hr.write2(nil, unhex(t, m[1].Payload))
	if err != nil || !bytes.Equal(msg2, unhex(t, m[1].Ciphertext)) {
		t.Fatalf("message 2: %v\n got %x\nwant %s", err, msg2, m[1].Ciphertext)
	}
	if p, err := hi.read2(nil, msg2); err != nil || !bytes.Equal(p, unhex(t, m[1].Payload)) {
		t.Fatalf("message 2 read: %v %x", err, p)
	}
	want := key32(t, e.Hash)
	if hi.sym.h != want || hr.sym.h != want {
		t.Fatalf("handshake hash: %x and %x, want %s", hi.sym.h, hr.sym.h, e.Hash)
	}
	var i1, i2, r1, r2 [keyLen]byte
	if err := hi.finish(&i1, &i2); err != nil {
		t.Fatal(err)
	}
	if err := hr.finish(&r1, &r2); err != nil || i1 != r1 || i2 != r2 {
		t.Fatalf("the two splits differ: %v", err)
	}
	// Messages 3 to 6: the initiator sends 3 and 5 under the first key, the
	// responder 4 and 6 under the second, each direction counting from 0.
	for i, k := range []struct {
		key *[keyLen]byte
		n   uint64
	}{{&i1, 0}, {&i2, 0}, {&i1, 1}, {&i2, 1}} {
		msg := m[2+i]
		ct, err := base.Seal(nil, k.key, nonce(k.n), nil, unhex(t, msg.Payload))
		if err != nil || !bytes.Equal(ct, unhex(t, msg.Ciphertext)) {
			t.Errorf("transport message %d: %v got %x want %s", 3+i, err, ct, msg.Ciphertext)
		}
	}
}
