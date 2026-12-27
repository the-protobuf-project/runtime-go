// Package peer is the Link interop peer: the program the C and Kotlin harnesses
// run, one process holding one link and doing only what its command line tells it
// (interop.md, "linkpeer 1").
//
// The lockstep profile drives a core directly with the virtual time of each
// command, so a run replays byte for byte. The real-time profile, started with
// --udp LOCAL_PORT PEER_PORT, drives a link of the program-facing layer over
// a UDP socket on the loopback interface with a real clock. Both print the
// banner "linkpeer 1" first and answer each command with lines on stdout.
//
//	linkpeer                        # lockstep, commands on stdin
//	linkpeer --udp 4000 4001        # real time
package peer
