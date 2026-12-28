// Package bench holds the Go program of the Link benchmarks (docs/benchmarks.md of the
// link repository) and the generated code of the bench service that it runs.
//
// The generated code is in generated/host and generated/device, copies of the golden
// files of the plugin (cases go_bench_host and go_bench_device); golden_test.go fails
// when a copy differs and says which cp makes them equal. The program is
// cmd/linkbench; its parts are the packages stats, report and runner.
package bench
