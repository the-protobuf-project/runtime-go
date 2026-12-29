// Package rollout decides whether a device is offered a release now: a test
// group first, then a growing share of the devices, with a pause and a stop when
// too many fail.
//
// Decide is a pure function. It reads no clock, no file and no network, so the
// same inputs give the same answer, and an answer can be explained later. The
// program keeps the facts: what each device reported, its groups, and how the
// attempts ended.
//
//	d := rollout.Decide(rollout.Input{Device: dev, Release: rel, Policy: policy, Fleet: counts, Now: time.Now().Unix()})
//	if d.Offer {
//		attempt, err := host.Run(ctx, release, updates.NewAttemptID(), updates.RunOptions{})
//	}
//
// A device is in a stage when its bucket, 0 to 9999, is below the share of the
// stage. The bucket comes from a hash of its id, so a larger share only adds
// devices, and every runtime gives a device the same bucket.
//
// The device decides again by its own rules when it gets the offer.
package rollout
