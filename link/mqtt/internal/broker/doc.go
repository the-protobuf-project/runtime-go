// Command broker is a small MQTT 5 broker for the tests of link/mqtt and of the
// starter over MQTT: one process on 127.0.0.1 built from mochi-mqtt, with
// switches for what a test needs from a broker that a real one does not do on
// request (a small Maximum Packet Size, a Receive Maximum, a refused
// subscription, a rejected PUBLISH, a PUBLISH that is taken and not delivered
// or delivered twice).
//
// It is a separate module so that the mochi-mqtt dependency never reaches a
// program that imports link/mqtt. Only tests and the examples build it, with
// go build, and start it on a loopback port; it is not a product and has no
// authentication, no TLS and no persistence.
package main
