package core

import (
	"errors"
	"testing"
)

// The negative cases of the Noise object: a changed byte, a point that gives
// nothing, a fault of the interface at each call.

type zeroDH struct{ Crypto }

// DH of a library that does not reject a low-order point: ok and all zero.
func (zeroDH) DH(out, _, _ *[keyLen]byte) (bool, error) {
	*out = [keyLen]byte{}
	return true, nil
}

type rejectDH struct{ Crypto }

func (rejectDH) DH(_, _, _ *[keyLen]byte) (bool, error) { return false, nil }

var (
	testPSK  = [keyLen]byte{1, 2, 3}
	testPro  = []byte("prologue")
	testEphI = [keyLen]byte{0x11, 0x22}
	testEphR = [keyLen]byte{0x33, 0x44}
)

// pair runs the two sides to the point of the first message and returns the
// objects and the message.
func noiseSides(tb testing.TB, ci, cr Crypto) (hi, hr *noiseHS, msg1 []byte) {
	tb.Helper()
	hi, hr = new(noiseHS), new(noiseHS)
	if err := hi.begin(ci, testPro, &testPSK); err != nil {
		tb.Fatal(err)
	}
	if err := hr.begin(cr, testPro, &testPSK); err != nil {
		tb.Fatal(err)
	}
	msg1, err := hi.write1(nil, nil)
	if err != nil || len(msg1) != keyLen+tagLen {
		tb.Fatalf("message 1: %v, %d bytes", err, len(msg1))
	}
	return hi, hr, msg1
}

func fixed(tb testing.TB, k [keyLen]byte) *fixedCrypto {
	return &fixedCrypto{Crypto: baseCrypto(tb), keys: [][keyLen]byte{k}}
}

func TestNoiseEveryChangedByteFails(t *testing.T) {
	for i := 0; i < keyLen+tagLen; i++ {
		_, hr, msg1 := noiseSides(t, fixed(t, testEphI), fixed(t, testEphR))
		msg1[i] ^= 0x80
		if _, err := hr.read1(nil, msg1); !errors.Is(err, errNoiseAuth) {
			t.Fatalf("message 1, byte %d changed: %v", i, err)
		}
	}
	for i := 0; i < keyLen+tagLen; i++ {
		hi, hr, msg1 := noiseSides(t, fixed(t, testEphI), fixed(t, testEphR))
		if _, err := hr.read1(nil, msg1); err != nil {
			t.Fatal(err)
		}
		msg2, err := hr.write2(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		msg2[i] ^= 1
		if _, err := hi.read2(nil, msg2); !errors.Is(err, errNoiseAuth) {
			t.Fatalf("message 2, byte %d changed: %v", i, err)
		}
	}
}

func TestNoiseWrongKeyAndWrongPrologue(t *testing.T) {
	var hi, hr noiseHS
	if err := hi.begin(fixed(t, testEphI), testPro, &testPSK); err != nil {
		t.Fatal(err)
	}
	other := testPSK
	other[31] ^= 1
	if err := hr.begin(fixed(t, testEphR), testPro, &other); err != nil {
		t.Fatal(err)
	}
	msg1, _ := hi.write1(nil, nil)
	if _, err := hr.read1(nil, msg1); !errors.Is(err, errNoiseAuth) {
		t.Fatalf("another key: %v", err)
	}
	var h3, h4 noiseHS
	_ = h3.begin(fixed(t, testEphI), testPro, &testPSK)
	_ = h4.begin(fixed(t, testEphR), append([]byte("x"), testPro...), &testPSK)
	msg1, _ = h3.write1(nil, nil)
	if _, err := h4.read1(nil, msg1); !errors.Is(err, errNoiseAuth) {
		t.Fatalf("another prologue: %v", err)
	}
}

func TestNoiseAllZeroAndRejectedX25519(t *testing.T) {
	for name, wrap := range map[string]func(Crypto) Crypto{
		"all zero": func(c Crypto) Crypto { return zeroDH{c} }, "rejected": func(c Crypto) Crypto { return rejectDH{c} },
	} {
		// responder: the DH of message 2 fails after message 1 verified
		_, hr, msg1 := noiseSides(t, fixed(t, testEphI), &fixedCrypto{Crypto: wrap(baseCrypto(t)), real: baseCrypto(t), keys: [][keyLen]byte{testEphR}})
		if _, err := hr.read1(nil, msg1); err != nil {
			t.Fatal(err)
		}
		if _, err := hr.write2(nil, nil); !errors.Is(err, errNoiseAuth) {
			t.Errorf("%s at the responder: %v", name, err)
		}
		// initiator: message 2 from a good responder, a library that fails to reject
		hi, hr2, m1 := noiseSides(t, &fixedCrypto{Crypto: wrap(baseCrypto(t)), real: baseCrypto(t), keys: [][keyLen]byte{testEphI}}, fixed(t, testEphR))
		if _, err := hr2.read1(nil, m1); err != nil {
			t.Fatal(err)
		}
		m2, err := hr2.write2(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hi.read2(nil, m2); !errors.Is(err, errNoiseAuth) {
			t.Errorf("%s at the initiator: %v", name, err)
		}
	}
}

// A fault at any call of the interface is errNoiseFault, never an auth failure.
func TestNoiseFaultAtEveryCall(t *testing.T) {
	run := func(side int, at int) (failed bool, err error) {
		fi, fr := fixed(t, testEphI), fixed(t, testEphR)
		switch side {
		case 0:
			fi.failAt = at
		case 1:
			fr.failAt = at
		}
		var hi, hr noiseHS
		if err = hi.begin(fi, testPro, &testPSK); err != nil {
			return fi.failed, err
		}
		if err = hr.begin(fr, testPro, &testPSK); err != nil {
			return fr.failed, err
		}
		msg1, err := hi.write1(nil, nil)
		if err != nil {
			return fi.failed, err
		}
		if side == 1 {
			if _, err = hr.read1(nil, msg1); err == nil {
				if _, err = hr.write2(nil, nil); err == nil {
					var a, b [keyLen]byte
					err = hr.finish(&a, &b)
				}
			}
			return fr.failed, err
		}
		_, _ = hr.read1(nil, msg1)
		msg2, _ := hr.write2(nil, nil)
		_, err = hi.read2(nil, msg2)
		if err == nil {
			var a, b [keyLen]byte
			err = hi.finish(&a, &b)
		}
		return fi.failed, err
	}
	for side := 0; side < 2; side++ {
		for at := 1; ; at++ {
			failed, err := run(side, at)
			if !failed {
				if err != nil {
					t.Fatalf("side %d: no fault made, error %v", side, err)
				}
				if at < 10 {
					t.Fatalf("side %d: only %d calls", side, at)
				}
				break
			}
			if !errors.Is(err, errNoiseFault) {
				t.Fatalf("side %d, call %d failed: %v", side, at, err)
			}
		}
	}
}
