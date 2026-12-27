package wire

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

// hx decodes a hex string with optional spaces; "-" is the empty string.
func hx(t testing.TB, s string) []byte {
	t.Helper()
	if s == "-" {
		return []byte{}
	}
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

// same fails the test when got and want differ.
func same(t testing.TB, what string, got, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Errorf("%s = % X, want % X", what, got, want)
	}
}
