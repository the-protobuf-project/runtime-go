// Command starter_host is the host of the starter: it talks to the device of
// examples/starter (the C device or the C++ device of runtime-cpp, a Go device, an
// ESP32-S3) and runs the eight phases of package host, over UDP or through an MQTT
// broker.
//
//	starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]
//	starter_host -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link]
//
// Over UDP it binds LOCAL_PORT (on 127.0.0.1 when the device is on this computer,
// so that no firewall asks) and sends to REMOTE_HOST:REMOTE_PORT (default
// 127.0.0.1). Over MQTT it connects to the broker and serves the one device ID on
// the topics PREFIX/ID/from-device and PREFIX/ID/to-device (spec.md 4.7). It
// prints a line for each step, each beginning with "host: ". Exit code 0: every
// check held; 1: a check failed, the link failed or the run was not over in 60 s;
// 2: usage; 4: the local UDP port is taken.
package main
