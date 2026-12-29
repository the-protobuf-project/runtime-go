// Firmware updates above Link: the updater's side.
//
// A module of its own, so that a program that only talks over a link does not
// take the messages of the updates service and what they import.
module github.com/the-protobuf-project/runtime-go/updates

go 1.26.4

replace github.com/the-protobuf-project/runtime-go/link => ../link

require (
	buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go v1.36.12-20260825204119-511051f7f437.2
	github.com/the-protobuf-project/runtime-go/link v0.0.0-00010101000000-000000000000
	google.golang.org/genproto/googleapis/api v0.0.0-20261214173527-5f09e1c32006
	google.golang.org/protobuf v1.36.12
)

require golang.org/x/sys v0.50.0 // indirect
