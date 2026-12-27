package mqtt

import (
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Absent stands for a value that the CONNACK does not carry: a Maximum Packet
// Size or a Receive Maximum.
const Absent = -1

// MinUnit is the smallest unit size: a Link packet is at least 20 bytes.
const MinUnit = 20

// MaxUnit is the largest unit: a Link packet is at most 65535 bytes.
const MaxUnit = 65535

// MaxInflight is the most unacknowledged PUBLISH packets in one direction.
const MaxInflight = 64

var (
	// ErrUnitTooSmall says that the unit size U is below 20 because of the
	// broker's Maximum Packet Size: the binding does not report transport up.
	ErrUnitTooSmall = errors.New("link/mqtt: the unit size is below 20")
	// ErrReceiveMaximumZero says that the CONNACK has a Receive Maximum of 0, a
	// protocol error of the broker: DISCONNECT with 0x82, no transport up.
	ErrReceiveMaximumZero = errors.New("link/mqtt: Receive Maximum of 0 in the CONNACK")
)

// remainingLength is the number of bytes of the remaining length field.
func remainingLength(rem int) int {
	switch {
	case rem < 128:
		return 1
	case rem < 16384:
		return 2
	}
	return 3
}

// packetSize is the size of a whole PUBLISH packet with a payload of u bytes.
func packetSize(u, topic, props int) int {
	rem := 2 + topic + 2 + props + u
	return 1 + remainingLength(rem) + rem
}

// UnitSize is the unit size U of spec.md 4.7 (Unit size, H exactly): the
// largest payload, not above min(65535, c), whose whole PUBLISH packet is not
// above p. c is the configured size; p is the Maximum Packet Size of the
// CONNACK or [Absent]; topic is the length of the full topic name (also with a
// Topic Alias); props is the length of the properties field with its own length
// byte (1 for none, 4 with a Topic Alias). A p that is the size of no packet
// (130, 16387) gives the U of p - 1. A c below 20 is [link.ErrInvalidArgument],
// whatever p is; a U below 20 is returned with [ErrUnitTooSmall].
func UnitSize(c, p, topic, props int) (int, error) {
	if c < MinUnit {
		return 0, fmt.Errorf("link/mqtt: configured unit size %d is below %d: %w", c, MinUnit, link.ErrInvalidArgument)
	}
	hi := min(MaxUnit, c)
	if p != Absent {
		lo := -1 // the largest payload that fits, found by bisection: the size grows with u
		for a, b := 0, hi; a <= b; {
			if m := (a + b) / 2; packetSize(m, topic, props) <= p {
				lo, a = m, m+1
			} else {
				b = m - 1
			}
		}
		hi = max(lo, 0)
		if lo < 0 {
			return 0, ErrUnitTooSmall
		}
	}
	if hi < MinUnit {
		return hi, ErrUnitTooSmall
	}
	return hi, nil
}

// InflightLimit is N of spec.md 4.7: the smaller of 64 and the Receive Maximum
// of the CONNACK ([Absent] counts as 65535). A Receive Maximum of 0 is
// [ErrReceiveMaximumZero].
func InflightLimit(rm int) (int, error) {
	if rm == 0 {
		return 0, ErrReceiveMaximumZero
	}
	if rm == Absent {
		rm = 65535
	}
	return min(MaxInflight, rm), nil
}
