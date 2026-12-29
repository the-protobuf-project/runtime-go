package updates_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/the-protobuf-project/runtime-go/updates"
	"github.com/the-protobuf-project/runtime-go/updates/internal/vec"
)

// testKey is the key of RFC 8032 section 7.1, TEST 1. It is public and for tests alone.
func testKey(t testing.TB) ed25519.PrivateKey {
	return ed25519.NewKeyFromSeed(vec.Hex(t, "9D61B19DEFFD5A60BA844AF492EC2CC44449C5697B326919703BAC031CAE7F60"))
}

// TestManifestVectors runs manifest.vec: the fields of each body, the bytes written again, and each signature.
func TestManifestVectors(t *testing.T) {
	keys := map[string]ed25519.PublicKey{}
	fields, signatures, verifies := 0, 0, 0
	for _, c := range vec.Read(t, "testdata/manifest.vec") {
		switch c.Kind {
		case "pubkey":
			keys[c.In["id"]] = vec.Hex(t, c.In["pub"])
		case "fields":
			fields++
			checkFields(t, c)
		case "verify":
			verifies++
			if ok := ed25519.Verify(vec.Hex(t, c.In["pub"]), vec.Hex(t, c.In["msg"]), vec.Hex(t, c.In["sig"])); ok != (c.Answer == "OK") {
				t.Errorf("%s: verifies %v, want %s", c.Name, ok, c.Answer)
			}
		case "offer":
			body := vec.Hex(t, c.In["body"])
			s := updates.Signed{Body: body, Signature: vec.Hex(t, c.In["sig"])}
			m, err := updates.DecodeManifest(body)
			if c.Answer == "BAD_MANIFEST" && err == nil {
				t.Errorf("%s: a bad manifest was read", c.Name)
			}
			if err != nil || m.Algorithm != updates.Ed25519 || c.In["sigcheck"] == "-" {
				continue
			}
			signatures++
			if !bytes.Equal(m.Encode(), body) {
				t.Errorf("%s: the body changed when it was written again", c.Name)
			}
			if err := s.Verify(keys[c.In["key_id"]]); (err == nil) != (c.In["sigcheck"] == "OK") {
				t.Errorf("%s: %v, want %s", c.Name, err, c.In["sigcheck"])
			}
		}
	}
	if fields != 5 || verifies != 3 || signatures < 200 {
		t.Errorf("%d fields, %d verifies and %d signatures ran", fields, verifies, signatures)
	}
}

func checkFields(t *testing.T, c vec.Case) {
	t.Helper()
	m, _ := updates.DecodeManifest(vec.Hex(t, c.In["body"])) // one case is a body that is refused, with fields that can still be read
	up := func(b []byte) string { return fmt.Sprintf("%X", b) }
	got := map[string]string{
		"sig_alg": fmt.Sprint(uint8(m.Algorithm)), "target": fmt.Sprint(m.Target), "image_size": fmt.Sprint(m.ImageSize), "image_digest": up(m.ImageDigest[:]), "version": m.Version.String(),
		"min_current_version": m.MinVersion.String(), "security_version": fmt.Sprint(m.SecurityVersion), "hw_mask": fmt.Sprint(m.Hardware), "product_id": up(m.Product[:]), "audience": up(m.Audience[:]),
	}
	for k, v := range got {
		if v != c.Out[k] {
			t.Errorf("%s: %s is %s, want %s", c.Name, k, v, c.Out[k])
		}
	}
}

func TestReleaseIsCheckedBeforeItIsSent(t *testing.T) {
	image := bytes.Repeat([]byte("firmware"), 100)
	m := updates.Manifest{ImageSize: uint32(len(image)), ImageDigest: sha256.Sum256(image), Version: updates.Version{Major: 1}, Hardware: 1}
	s, err := updates.Sign(m, 7, testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	if verr := s.Verify(testKey(t).Public().(ed25519.PublicKey)); verr != nil {
		t.Error(verr)
	}
	if _, rerr := updates.NewRelease(s, bytes.NewReader(image), int64(len(image))); rerr != nil {
		t.Error(rerr)
	}
	other := append([]byte(nil), image...)
	other[5]++
	if _, rerr := updates.NewRelease(s, bytes.NewReader(other), int64(len(other))); !errors.Is(rerr, updates.ErrImageMismatch) {
		t.Errorf("a changed image: %v", rerr)
	}
	if _, rerr := updates.NewRelease(s, bytes.NewReader(image), 10); !errors.Is(rerr, updates.ErrImageMismatch) {
		t.Errorf("a short image: %v", rerr)
	}
	b, err := s.MarshalBinary()
	if err != nil || len(b) != 176 {
		t.Fatalf("%d bytes, %v", len(b), err)
	}
	var back updates.Signed
	if err := back.UnmarshalBinary(b); err != nil || back.KeyID != 7 || !bytes.Equal(back.Body, s.Body) || !bytes.Equal(back.Signature, s.Signature) {
		t.Errorf("read back %+v, %v", back, err)
	}
	if back.Body[20]++; back.Verify(testKey(t).Public().(ed25519.PublicKey)) == nil {
		t.Error("a changed manifest verifies")
	}
}

func TestVersionsAreOrderedAndNamed(t *testing.T) {
	order := []string{"0.0.0.0", "1.2.3.4", "1.2.3.5", "1.2.4.0", "1.3.0.0", "128.0.32768.2147483648", "255.255.65535.4294967295"}
	for i, a := range order {
		x, err := updates.ParseVersion(a)
		if err != nil || x.String() != a {
			t.Fatalf("%s: %v, %v", a, x, err)
		}
		for j, b := range order {
			y, _ := updates.ParseVersion(b)
			if (x.Compare(y) < 0) != (i < j) || (x.Compare(y) == 0) != (i == j) {
				t.Errorf("%s and %s compare as %d", a, b, x.Compare(y))
			}
		}
	}
	for _, bad := range []string{"", "1.2.3.4.5", "256", "1.-1", "a"} {
		if _, err := updates.ParseVersion(bad); err == nil {
			t.Errorf("%q is a version", bad)
		}
	}
	b, err := json.Marshal(updates.Attempt{To: updates.Version{Major: 2}, State: updates.StateTrial, Reason: updates.ReasonBusy})
	if err != nil || !bytes.Contains(b, []byte(`"To":"2.0.0.0"`)) || !bytes.Contains(b, []byte(`"State":"trial"`)) {
		t.Errorf("%s, %v", b, err)
	}
}
