// Package vec reads the .linkvec test vectors of spec vectors.md and runs each
// case against a [core.Core], so that one runner passes every shared vector.
//
// It parses the format "linkvec 1" (the link lines, the steps that enter the
// core, the steps that only set something, the checks and the function cases),
// builds a core for each case with a recording listener and a fake clock, runs
// the steps in order and compares what the file states. It is the Go twin of the
// Kotlin runner in runtime-kotlin link/tests/vectors.
//
//	for _, c := range vec.ParseFile(path) { err := vec.Run(c) }
package vec
