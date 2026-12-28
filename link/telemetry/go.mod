// The adapter of the call tracing of Link to runtime-go's telemetry contracts is a
// module of its own, so that the link module takes no new dependency: its
// go.mod stays what it was (docs/tracing-adapters.md, section 1). It imports the
// contracts of runtime-go/telemetry, never the SDK behind observability; the
// application builds the Signals and passes them in.
module github.com/the-protobuf-project/runtime-go/link/telemetry

go 1.26.4

replace github.com/the-protobuf-project/runtime-go/link => ../

replace github.com/the-protobuf-project/runtime-go/telemetry => ../../telemetry

require (
	github.com/the-protobuf-project/runtime-go/link v0.0.0-00010101000000-000000000000
	github.com/the-protobuf-project/runtime-go/telemetry v0.0.0-00010101000000-000000000000
)
