// Command linkpeer is the Go peer of the Link interop test.
//
// Build it and name it on the command line of the orchestrator of runtime-cpp:
//
//	go build -o /tmp/linkpeer ./cmd/linkpeer
//	bazel run //link/tests/interop:interop -- --a /tmp/linkpeer --b <C peer> --seeds 3 --messages 500
//
// It is a thin main over package internal/peer; see interop.md for the grammar.
package main
