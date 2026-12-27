// The payload messages of the starter (acme/thermo/v1/thermo.proto), as protoc-gen-go writes them.
//
// The generated service code of the starter imports its messages from
// example.test/gen/acme/thermo/v1, the package name that the golden cases of
// protoc-gen-link use (docs/generator.md 12.15). A module of its own gives that
// path a place without changing a byte of the service code; the examples module
// finds it through a replace directive; the underscore in the name of this folder keeps
// the docs generator from listing it as a module of its own. Regenerate it with ../regen.sh.
module example.test/gen

go 1.26.4

require (
	buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go v1.36.12-20260825204119-511051f7f437.2
	google.golang.org/genproto/googleapis/api v0.0.0-20261214173527-5f09e1c32006
	google.golang.org/protobuf v1.36.12
)
