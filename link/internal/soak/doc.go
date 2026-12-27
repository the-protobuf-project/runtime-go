// Package soak is the workload of the soak tests of Link: a mix of acknowledged
// publishes, calls and the three stream shapes, in both directions between two
// links, checked for delivery exactly once and in order per channel. It is test
// support: the tests of the root, memory, udp and serial call [Run] over their
// own wire, so that one workload proves every transport.
package soak
