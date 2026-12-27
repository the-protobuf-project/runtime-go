// Package protobuf is the Link codec for protocol buffers, codec id 1.
//
// It is the codec to reach for when message volume matters and the one that
// nanopb on the device speaks. Every value handed to it must be a
// [google.golang.org/protobuf/proto.Message]: a plain struct is an error at the
// call that did it, not a payload nobody can read.
//
//	cfg := link.NewConfig(link.WithCodecs(protobuf.Codec))
//	l, err := udp.Connect(ctx, "192.0.2.7:4000", cfg)
package protobuf
