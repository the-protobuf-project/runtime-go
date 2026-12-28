// Package starter is the starter of Link in Go: the Thermometer service of
// examples/starter of the link repository, with a host and a device.
//
// The service code under generated/ is what protoc-gen-link writes for the target
// go, one run for each role (docs/generator.md 12.15), kept as copies: a test
// compares each file, byte for byte, with the golden file of the plugin. The
// payload messages are those of protoc-gen-go, in the module example.test/gen next
// to this one (../_gen: a folder with an underscore, so that the Go tool and the docs
// generator leave it alone), made by ../regen.sh.
//
//   - host is the host: it opens a link over UDP or any other transport and runs
//     eight phases (or, with Bounds, the case bounds) against any device that serves
//     the starter, the C device and the C++ device of runtime-cpp included.
//   - device is a device written against the generated role=device code.
//   - cmd/starter_host is the host program, over UDP (starter_host LOCAL_PORT
//     REMOTE_PORT [REMOTE_HOST]) or through an MQTT broker (starter_host -mqtt URL
//     -device ID).
//   - cmd/starter_device is the device program over an MQTT broker (starter_device
//     -mqtt URL -device ID), for a host of any language behind the same broker.
package starter
