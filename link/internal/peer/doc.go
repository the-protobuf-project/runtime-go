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
//	linkpeer --can-udp 4000 4001    # real time, units as CAN frames in datagrams (add --fd for CAN FD)
//
// The CAN mode (--can-udp, FLAGS 5 in the init line) carries the units as ISO-TP messages of the CAN binding,
// one CAN frame in each datagram; the identifiers and the frame format are in rtcan.go.
//
// A lockstep peer started with --key HEX64 (and --key-id N, --wrong-key) makes
// every link it builds a required side of spec section 10 (interop.md section
// 10): it prints event SECURITY_REFUSED STATUS, event SECURITY_DIFFERS 0 and
// event LOST 7, and exits with 2, before the banner, for a bad option or a
// provider that fails its self-test. The key is the test key of a run: it
// protects nothing, and the design needs an independent review.
package peer
