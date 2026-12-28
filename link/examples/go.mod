// The examples are their own module.
//
// They import the link module by its path, as an outside program does, and the
// payload messages of the starter from example.test/gen (see _gen/go.mod). An
// example is a program: keeping it out of the link module keeps go build ./...
// of the runtime from depending on a demo.
module github.com/the-protobuf-project/runtime-go/link/examples

go 1.26.4

replace github.com/the-protobuf-project/runtime-go/link => ../

replace example.test/gen => ./_gen

require (
	example.test/gen v0.0.0-00010101000000-000000000000
	github.com/the-protobuf-project/runtime-go/link v0.0.0-00010101000000-000000000000
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/oklog/ulid/v2 v2.1.2 // indirect
	github.com/the-protobuf-project/runtime-go/telemetry v0.0.0-20261118052056-98385b147b4d // indirect
	github.com/the-protobuf-project/runtime-go/ulid v0.0.0-20261118052056-98385b147b4d // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
)

require (
	buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go v1.36.12-20260825204119-511051f7f437.2 // indirect
	connectrpc.com/connect v1.20.0
	github.com/eclipse/paho.golang v0.24.0 // indirect
	github.com/the-protobuf-project/runtime-go/streams v0.0.0-00010101000000-000000000000
	golang.org/x/sys v0.50.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261214173527-5f09e1c32006 // indirect
	google.golang.org/grpc v1.86.0
)

replace github.com/the-protobuf-project/runtime-go/streams => ../../streams
