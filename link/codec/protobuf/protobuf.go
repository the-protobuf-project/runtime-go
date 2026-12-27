package protobuf

import "github.com/the-protobuf-project/runtime-go/link"

// Codec is codec id 1 of spec.md section 9.1.
var Codec link.Codec = codec{}

type codec struct{}

func (codec) ID() uint8 { return link.CodecProtobuf }

// Marshal encodes a proto.Message and refuses anything else with
// [link.ErrInvalidArgument]. The body imports google.golang.org/protobuf/proto
// (v1.36.12 is in the module cache) in work package C.
func (codec) Marshal(v any) ([]byte, error) { return nil, link.ErrNotImplemented }

// Unmarshal decodes into a proto.Message and refuses anything else.
func (codec) Unmarshal(data []byte, dest any) error { return link.ErrNotImplemented }
