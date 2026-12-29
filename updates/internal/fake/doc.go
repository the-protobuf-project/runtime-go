// Package fake is a device for the tests of the updater: the updates service over
// a link with an image slot in memory. It checks signatures and digests as a
// device does, and restarts by closing its link and opening another.
package fake
