module github.com/the-protobuf-project/runtime-go/interfaces

go 1.26.4

require (
	github.com/the-protobuf-project/runtime-go/database v0.0.0-20261118052056-98385b147b4d
	github.com/the-protobuf-project/runtime-go/telemetry v0.0.0-20261118052056-98385b147b4d
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/sys v0.50.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261110000943-09e21b237f2c // indirect
)

// database is versioned alongside this module in runtime-go and has no
// published tag of its own, so it resolves from the tree rather than the proxy.
replace github.com/the-protobuf-project/runtime-go/database => ../database

replace github.com/the-protobuf-project/runtime-go/cache => ../cache

replace github.com/the-protobuf-project/runtime-go/observability => ../observability

replace github.com/the-protobuf-project/runtime-go/telemetry => ../telemetry

replace github.com/the-protobuf-project/runtime-go/ulid => ../ulid
