// Package protobuf is the Link codec for Protocol Buffers messages: codec id 1 of
// spec.md section 9.1, over google.golang.org/protobuf.
//
//	cfg := link.NewConfig(link.WithCodecs(protobuf.Codec))
//	l, _ := udp.Connect(ctx, "192.0.2.7:4000", cfg)
//	d, err := link.Call[*emptypb.Empty, *durationpb.Duration](ctx, l, method, &emptypb.Empty{})
//
// A value is a [proto.Message], so the type parameters of the typed functions of
// package link are the pointer types of the generated messages. Marshal is not
// deterministic unless [WithDeterministic] says so, and both directions are
// bounded: a message above [WithMaxSize] is [link.ErrTooLarge] when encoding and
// when decoding, and a payload that does not parse, or a destination that is not
// a message, is [link.ErrInvalidArgument].
//
// [proto.Message]: https://pkg.go.dev/google.golang.org/protobuf/proto#Message
package protobuf
