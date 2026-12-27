package crypto_test

import (
	"bytes"
	"encoding/hex"
	"testing"
)

const (
	rfc8439Text = "Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it."
	rfc8439CT   = "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d63dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b3692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc3ff4def08e4b7a9de576d26586cec64b6116"
	rfc8439Tag  = "1ae10b594f09e26a7e902ecbd0600691"
)

func rfc8439(t *testing.T) (key *[32]byte, nonce *[12]byte, aad []byte) {
	t.Helper()
	key = arr(t, "808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f")
	nonce = new([12]byte)
	copy(nonce[:], unhex(t, "070000004041424344454647"))
	return key, nonce, unhex(t, "50515253c0c1c2c3c4c5c6c7")
}

func TestChaCha20Poly1305RFC8439(t *testing.T) { // test_suite_chachapoly.data, RFC 8439 section 2.8.2
	p := provider(t)
	key, nonce, aad := rfc8439(t)
	sealed, err := p.Seal(nil, key, nonce, aad, []byte(rfc8439Text))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(sealed) != rfc8439CT+rfc8439Tag {
		t.Fatalf("sealed: %x", sealed)
	}
	plain, ok, err := p.Open(nil, key, nonce, aad, sealed)
	if err != nil || !ok || string(plain) != rfc8439Text {
		t.Fatalf("open: ok %v err %v", ok, err)
	}
	inplace := append([]byte(rfc8439Text), make([]byte, 16)...)[:len(rfc8439Text)]
	got, err := p.Seal(inplace[:0], key, nonce, aad, inplace)
	if err != nil || !bytes.Equal(got, sealed) {
		t.Fatalf("seal over its plaintext differs: %v", err)
	}
}

func TestOpenRefusesWhatWasChanged(t *testing.T) {
	p := provider(t)
	key, nonce, aad := rfc8439(t)
	good := unhex(t, rfc8439CT+rfc8439Tag)
	try := func(name string, in []byte, k *[32]byte, n *[12]byte, a []byte, want bool) {
		_, ok, err := p.Open(nil, k, n, a, in)
		if err != nil || ok != want {
			t.Errorf("%s: ok %v err %v, want %v", name, ok, err, want)
		}
	}
	try("good", good, key, nonce, aad, true)
	for _, i := range []int{0, 50, len(good) - 17, len(good) - 16, len(good) - 1} {
		bad := append([]byte(nil), good...)
		bad[i] ^= 1
		try("byte changed", bad, key, nonce, aad, false)
	}
	k2, n2 := *key, *nonce
	k2[0] ^= 1
	n2[11] ^= 1
	try("key", good, &k2, nonce, aad, false)
	try("nonce", good, key, &n2, aad, false)
	try("aad", good, key, nonce, append([]byte{0}, aad...), false)
	try("short", good[:15], key, nonce, aad, false)
}

func TestHMACRFC4231(t *testing.T) { // test_suite_psa_crypto.data: test cases 1, 2, 3 and 6
	p := provider(t)
	mac := func(key, a, b []byte) string {
		var out [32]byte
		if err := p.HMAC(&out, key, a, b); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(out[:])
	}
	cases := []struct {
		key, msg []byte
		want     string
	}{
		{unhex(t, "0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"), []byte("Hi There"), "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"},
		{[]byte("Jefe"), []byte("what do ya want for nothing?"), "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"},
		{bytes.Repeat([]byte{0xaa}, 20), bytes.Repeat([]byte{0xdd}, 50), "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe"},
		{bytes.Repeat([]byte{0xaa}, 131), []byte("Test Using Larger Than Block-Size Key - Hash Key First"), "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"},
	}
	for i, c := range cases {
		if got := mac(c.key, c.msg, nil); got != c.want {
			t.Errorf("RFC 4231 case %d: %s", i, got)
		}
	}
	if mac([]byte("Jefe"), []byte("what do ya "), []byte("want for nothing?")) != cases[1].want {
		t.Error("the two-part input is not the concatenation")
	}
}

func TestHMACOutputMayBeAnInput(t *testing.T) {
	p := provider(t)
	b := bytes.Repeat([]byte("0123456789abcdef"), 2)
	var want, key [32]byte
	copy(key[:], bytes.Repeat([]byte{0x0b}, 32))
	m1 := bytes.Repeat([]byte{5}, 32)
	if err := p.HMAC(&want, key[:], m1, b); err != nil {
		t.Fatal(err)
	}
	k := key // out is the key
	if err := p.HMAC(&k, k[:], m1, b); err != nil || k != want {
		t.Fatalf("out is the key: %v", err)
	}
	var out [32]byte // out is the first part
	copy(out[:], m1)
	if err := p.HMAC(&out, key[:], out[:], b); err != nil || out != want {
		t.Fatalf("out is the first part: %v", err)
	}
	copy(out[:], b) // out is the second part
	if err := p.HMAC(&out, key[:], m1, out[:]); err != nil || out != want {
		t.Fatalf("out is the second part: %v", err)
	}
}

// RFC 5869 (HKDF-SHA-256), test_suite_psa_crypto.data, built from the HMAC of the interface: the extract and the expand that Noise's HKDF is made of.
func TestHKDFRFC5869FromHMAC(t *testing.T) {
	p := provider(t)
	mac := func(key []byte, parts ...[]byte) []byte {
		var out [32]byte
		var a, b []byte
		if len(parts) > 0 {
			a = parts[0]
		}
		if len(parts) > 1 {
			b = parts[1]
		}
		if err := p.HMAC(&out, key, a, b); err != nil {
			t.Fatal(err)
		}
		return out[:]
	}
	expand := func(prk, info []byte, n int) []byte {
		var okm, prev []byte
		for i := byte(1); len(okm) < n; i++ {
			prev = mac(prk, append(append([]byte(nil), prev...), info...), []byte{i})
			okm = append(okm, prev...)
		}
		return okm[:n]
	}
	ikm := bytes.Repeat([]byte{0x0b}, 22)
	prk := mac(unhex(t, "000102030405060708090a0b0c"), ikm)
	if hex.EncodeToString(prk) != "077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5" {
		t.Errorf("case 1 PRK: %x", prk)
	}
	if got := expand(prk, unhex(t, "f0f1f2f3f4f5f6f7f8f9"), 42); hex.EncodeToString(got) !=
		"3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865" {
		t.Errorf("case 1 OKM: %x", got)
	}
	prk = mac(make([]byte, 32), ikm) // case 3: no salt (HashLen zero bytes), no info
	if hex.EncodeToString(prk) != "19ef24a32c717b167f33a91d6f648bdf96596776afdb6377ac434c1c293ccb04" {
		t.Errorf("case 3 PRK: %x", prk)
	}
	if got := expand(prk, nil, 42); hex.EncodeToString(got) !=
		"8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8" {
		t.Errorf("case 3 OKM: %x", got)
	}
}

func TestEqualAndWipe(t *testing.T) {
	p := provider(t)
	a, b := []byte{1, 2, 3, 4}, []byte{1, 2, 3, 4}
	if !p.Equal(a, b) || p.Equal(a, []byte{1, 2, 3, 5}) || p.Equal(a, a[:3]) {
		t.Fatal("Equal")
	}
	p.Wipe(a)
	if !bytes.Equal(a, make([]byte, 4)) {
		t.Fatal("Wipe")
	}
}
