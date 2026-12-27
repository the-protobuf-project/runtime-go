// Command starter_host is the host of the starter over UDP: it talks to the device
// of examples/starter (the C device or the C++ device of runtime-cpp, a Go device, an
// ESP32-S3) and runs the eight phases of package host.
//
//	starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]
//
// It binds LOCAL_PORT (on 127.0.0.1 when the device is on this computer, so that no
// firewall asks), sends to REMOTE_HOST:REMOTE_PORT (default 127.0.0.1) and prints a
// line for each step, each beginning with "host: ". Exit code 0: every check held;
// 1: a check failed, the link failed or the run was not over in 60 s; 2: usage;
// 4: the local port is taken.
package main
