package rollout

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
)

// all is the whole of the devices, and the number of buckets.
const all = 10000

// Bucket is the place of a device in the rollout, 0 to 9999: the first 8 bytes
// of SHA-256(salt, a zero byte, id) as a big endian number, modulo 10000.
func Bucket(salt, id string) int {
	sum := sha256.Sum256([]byte(salt + "\x00" + id))
	return int(binary.BigEndian.Uint64(sum[:]) % all)
}

// Decide says whether the device is offered the release now, and why. The first
// rule that matches decides.
func Decide(in Input) Decision {
	salt := in.Policy.Salt
	if salt == "" {
		salt = in.Release.ID
	}
	d := Decision{Bucket: Bucket(salt, in.Device.ID)}
	if !in.valid() {
		d.Reason = InvalidPolicy
		return d
	}
	d.SuggestStop = in.Policy.Stop.met(in.Fleet)
	if d.Reason = in.hold(); d.Reason != "" {
		return d
	}
	if end := in.Device.LastFailure + in.Policy.RetryBackoff; in.Device.Failures > 0 && in.Now < end {
		d.Reason, d.Next = Backoff, end
		return d
	}
	switch {
	case in.Policy.Paused:
		d.Reason = Paused
	case d.SuggestStop:
		d.Reason = StoppedByFailureRate
	case in.Policy.Pause.met(in.Fleet):
		d.Reason = PausedByFailureRate
	case overlap(in.Device.Groups, in.Policy.TestGroups):
		d.Offer, d.Reason = true, TestGroup
	default:
		in.stage(&d)
	}
	return d
}

// hold is the first rule about this device and this release that holds an offer back, or "".
func (in *Input) hold() Reason {
	dev, m, p := &in.Device, &in.Release.Manifest, &in.Policy
	switch {
	case in.Release.Withdrawn:
		return Withdrawn
	case dev.Product != m.Product, m.Hardware>>dev.Hardware&1 == 0, m.Audience != [16]byte{} && m.Audience != dev.Audience, dev.SecurityVersion > m.SecurityVersion:
		return NotApplicable
	case dev.Running.Compare(m.Version) >= 0:
		return AlreadyCurrent
	case dev.Running.Compare(m.MinVersion) < 0:
		return NeedsIntermediate
	case overlap(dev.Groups, p.DenyGroups):
		return DeniedGroup
	case len(p.OnlyGroups) > 0 && !overlap(dev.Groups, p.OnlyGroups):
		return NotInAudience
	case int64(dev.Failures) >= int64(p.MaxAttempts):
		return AttemptsExhausted
	}
	return ""
}

// stage decides by the last stage that is open.
func (in *Input) stage(d *Decision) {
	stages := in.Policy.Stages
	open := 0
	for open < len(stages) && stages[open].At <= in.Now {
		open++
	}
	switch {
	case open == 0:
		d.Reason = NotOpen
	case d.Bucket < stages[open-1].Share:
		d.Offer, d.Reason = true, InStage
		return
	default:
		d.Reason = NotInStage
	}
	if open < len(stages) {
		d.Next = stages[open].At
	}
}

func (r Rule) met(f Fleet) bool {
	return f.Ended >= r.MinSample && int64(f.Failed)*all > int64(r.MaxFailures)*int64(f.Ended)
}

func overlap(a, b []string) bool {
	return slices.ContainsFunc(a, func(s string) bool { return slices.Contains(b, s) })
}
