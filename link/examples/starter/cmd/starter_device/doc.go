// Command starter_device is the starter device in Go over an MQTT broker: the
// Thermometer service of examples/starter on the generated code of the role
// device, for a host of any language that reaches it through the same broker.
//
//	starter_device -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link] [-seconds N]
//
// The device connects to the broker as client ID, subscribes to
// PREFIX/ID/to-device and publishes on PREFIX/ID/from-device (spec.md 4.7). It runs
// until SIGINT or SIGTERM, or for N seconds when given, and says what it does in
// lines that begin with "device: ", the lines of the C device ("listening" and
// "stopped" included). Exit code 0: it ran and stopped; 1: it could not start;
// 2: usage.
package main
