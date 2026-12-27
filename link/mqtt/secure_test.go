package mqtt_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	linkcrypto "github.com/the-protobuf-project/runtime-go/link/crypto"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

var (
	secretText = []byte("TOPSECRET-PAYLOAD-")
	secretPub  = link.Topic{ID: 32, Channel: 1, Acknowledged: true}
	secretCall = link.Method{ID: 33, Channel: 2}
)

// protectedConfig is cfg() with the pre-shared key of the test: no secret, it
// protects nothing outside this test. A nil key leaves the link off.
func protectedConfig(t *testing.T, on bool) link.Config {
	t.Helper()
	c := cfg()
	if !on {
		return c
	}
	p, err := linkcrypto.New()
	if err != nil {
		t.Fatal(err)
	}
	key := [32]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32}
	c.Security = &link.Security{Crypto: p, KeyID: 7, Keys: func(id uint8, out *[32]byte) bool {
		*out = key
		return id == 7
	}}
	return c
}

// sendSecrets runs an acknowledged publish and a call, both with the secret in
// the payload, and returns every payload of every PUBLISH that the two clients sent.
func sendSecrets(t *testing.T, on bool) [][]byte {
	t.Helper()
	b := startBroker(t)
	ds, hs := newSide(t, b), newSide(t, b)
	host, err := mqtt.Listen(bg, protectedConfig(t, on), hs.opts(mqtt.WithUnitSize(200))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close() })
	d, err := mqtt.Connect(bg, protectedConfig(t, on), ds.opts(mqtt.WithUnitSize(200), mqtt.WithDeviceID("dev-sec"))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	h, _, err := host.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	for _, l := range []link.Link{d, h} {
		if err = l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sub, err := link.Subscribe[[]byte](ctx, h, secretPub)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := link.Serve(h, secretCall, func(_ context.Context, q []byte) ([]byte, error) { return append([]byte("reply:"), q...), nil })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	secret := bytes.Repeat(secretText, 12)
	if err = link.Publish(ctx, d, secretPub, secret); err != nil {
		t.Fatal(err)
	}
	if m := <-sub; !bytes.Equal(m, secret) {
		t.Fatal("the host got other bytes than the device sent")
	}
	reply, err := link.Call[[]byte, []byte](ctx, d, secretCall, secret)
	if err != nil || !bytes.Equal(reply, append([]byte("reply:"), secret...)) {
		t.Fatalf("call: %v", err)
	}
	var all [][]byte
	for _, s := range []*side{ds, hs} {
		s.w.mu.Lock()
		for _, p := range s.w.Pubs {
			all = append(all, p.Payload)
		}
		s.w.mu.Unlock()
	}
	return all
}

// TestProtectedSessionHidesThePayload: with security on at both ends, no PUBLISH
// that the broker sees holds a byte of the secret, and the same run with security
// off does (so that the check can see what it looks for).
func TestProtectedSessionHidesThePayload(t *testing.T) {
	plain := false
	for _, p := range sendSecrets(t, false) {
		plain = plain || bytes.Contains(p, secretText)
	}
	if !plain {
		t.Fatal("the unprotected run does not show the payload: the check proves nothing")
	}
	pubs := sendSecrets(t, true)
	if len(pubs) == 0 {
		t.Fatal("no PUBLISH was seen")
	}
	for i, p := range pubs {
		for j := 0; j+4 <= len(secretText); j++ {
			if bytes.Contains(p, secretText[j:j+4]) {
				t.Fatalf("PUBLISH %d holds bytes of the secret in clear: %x", i, p)
			}
		}
	}
}
