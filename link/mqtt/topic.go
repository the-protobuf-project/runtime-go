package mqtt

import (
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Direction is which way a unit goes on a topic of this binding (spec.md 4.7).
type Direction uint8

// The two directions: the last level of a topic name.
const (
	// FromDevice is the topic a device publishes on and its host subscribes to.
	FromDevice Direction = iota + 1
	// ToDevice is the topic a host publishes on and its device subscribes to.
	ToDevice
)

// String returns the last level of the topic name of d, or "invalid".
func (d Direction) String() string {
	switch d {
	case FromDevice:
		return "from-device"
	case ToDevice:
		return "to-device"
	}
	return "invalid"
}

// The limits of the names (spec.md 4.7 Topics and Limits).
const (
	// DefaultPrefix is the prefix of the specification, so that two ends that were given nothing agree.
	DefaultPrefix = "tpp/link"
	// MaxPrefix is the longest prefix, in bytes.
	MaxPrefix = 128
	// MaxDeviceID is the longest device_id, in bytes.
	MaxDeviceID = 64
	// MaxTopic is the longest topic name of the binding, in bytes.
	MaxTopic = MaxPrefix + 1 + MaxDeviceID + 1 + len("from-device")
)

// nameByte reports whether c is one of A-Z, a-z, 0-9, dot, underscore and hyphen.
func nameByte(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
}

func allNameBytes(s string) bool {
	for i := 0; i < len(s); i++ {
		if !nameByte(s[i]) {
			return false
		}
	}
	return true
}

// ValidDeviceID reports whether id is 1 to 64 bytes of A-Z, a-z, 0-9, dot,
// underscore and hyphen.
func ValidDeviceID(id string) bool {
	return len(id) >= 1 && len(id) <= MaxDeviceID && allNameBytes(id)
}

// ValidPrefix reports whether p is one or more levels of the same characters,
// separated by one slash, no empty level, at most 128 bytes: so it is not empty,
// has no wildcard and does not start with a dollar sign.
func ValidPrefix(p string) bool {
	if len(p) == 0 || len(p) > MaxPrefix {
		return false
	}
	for _, level := range strings.Split(p, "/") {
		if len(level) == 0 || !allNameBytes(level) {
			return false
		}
	}
	return true
}

// TopicName returns the topic name of a PUBLISH of this binding:
// prefix/device_id/from-device or prefix/device_id/to-device. A prefix or a
// device_id that breaks its rules, or a direction that is not one of the two,
// is [link.ErrInvalidArgument]: no topic is built from anything unchecked.
func TopicName(prefix, deviceID string, d Direction) (string, error) {
	switch {
	case !ValidPrefix(prefix):
		return "", fmt.Errorf("link/mqtt: prefix %q breaks the rules of spec.md 4.7: %w", prefix, link.ErrInvalidArgument)
	case !ValidDeviceID(deviceID):
		return "", fmt.Errorf("link/mqtt: device_id %q breaks the rules of spec.md 4.7: %w", deviceID, link.ErrInvalidArgument)
	case d != FromDevice && d != ToDevice:
		return "", fmt.Errorf("link/mqtt: direction %d: %w", d, link.ErrInvalidArgument)
	}
	return prefix + "/" + deviceID + "/" + d.String(), nil
}

// ParseTopic returns the device_id of a received topic name that is exactly
// prefix/device_id/direction for this prefix and direction, with a valid
// device_id, compared byte for byte. Any other name (another direction or
// prefix, an extra or missing level, a bad device_id) is
// [link.ErrInvalidArgument].
func ParseTopic(prefix, topic string, d Direction) (string, error) {
	bad := fmt.Errorf("link/mqtt: %q is not a topic name of this binding: %w", topic, link.ErrInvalidArgument)
	rest, ok := strings.CutPrefix(topic, prefix+"/")
	if !ok || !ValidPrefix(prefix) || d != FromDevice && d != ToDevice {
		return "", bad
	}
	id, last, ok := strings.Cut(rest, "/")
	if !ok || last != d.String() || !ValidDeviceID(id) {
		return "", bad
	}
	return id, nil
}
