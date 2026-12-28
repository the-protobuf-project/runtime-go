// Package device is a device of the starter written against the generated code
// of the role device: a ring of the last 60 readings, a reading published every
// interval, ConfigureReporting and ReplayReadings. It does what the C device of
// runtime-cpp does (the ramp from 10.00 degrees, the interval from 100 ms to 60 s,
// a count from 1 to 60) and says the same lines, so that a host cannot tell them
// apart; it exists to test the host and the generated code without a board. A value
// outside the contract is refused with INVALID_ARGUMENT and changes nothing; the
// limits themselves are accepted (examples/starter/README.md of the link repository,
// "What the Thermometer does with a value outside the contract").
package device
