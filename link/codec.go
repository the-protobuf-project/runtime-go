package link

import (
	"encoding/json"
	"fmt"
)

// The codec ids of spec.md section 9.1. Link never looks inside a payload.
const (
	CodecRaw         uint8 = 0
	CodecProtobuf    uint8 = 1
	CodecFlatBuffers uint8 = 2
	CodecCapnp       uint8 = 3
	CodecCBOR        uint8 = 4
	CodecJSON        uint8 = 5
)

// Codec turns a caller's model into bytes and back, as runtime-go's
// streams.Codec does. The one difference is the identity: Link negotiates codecs
// in SETUP by their one-byte id and sends no name per message, so ID replaces
// Name. A protobuf adapter is runtime-go/link/codec/protobuf.
type Codec interface {
	// ID is the codec id on the wire; it has to stay stable.
	ID() uint8
	// Marshal encodes a value.
	Marshal(v any) ([]byte, error)
	// Unmarshal decodes into dest, which is a non-nil pointer.
	Unmarshal(data []byte, dest any) error
}

// Payload is the bytes of a message with the codec that decodes them.
type Payload struct {
	data  []byte
	codec Codec
}

// Bytes returns the payload as it arrived.
func (p Payload) Bytes() []byte { return p.data }

// Decode decodes the payload into dest with the codec of the session.
// An empty payload decodes into nothing without a codec; a codec that panics
// is an error.
func (p Payload) Decode(dest any) (err error) {
	if p.codec == nil {
		if len(p.data) == 0 {
			return nil
		}
		return fmt.Errorf("link: no codec for this payload: %w", ErrNoCodec)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("link: codec %d panicked decoding into %T: %v", p.codec.ID(), dest, r)
		}
	}()
	return p.codec.Unmarshal(p.data, dest)
}

// Raw is codec id 0: the payload is application-defined bytes. It encodes a
// []byte as it is and decodes into a *[]byte.
var Raw Codec = rawCodec{}

type rawCodec struct{}

func (rawCodec) ID() uint8 { return CodecRaw }

func (rawCodec) Marshal(v any) ([]byte, error) {
	switch b := v.(type) {
	case []byte:
		return b, nil
	case nil:
		return nil, nil
	}
	return nil, fmt.Errorf("link: the raw codec encodes a []byte, not %T: %w", v, ErrInvalidArgument)
}

func (rawCodec) Unmarshal(data []byte, dest any) error {
	p, ok := dest.(*[]byte)
	if !ok {
		return fmt.Errorf("link: the raw codec decodes into a *[]byte, not %T: %w", dest, ErrInvalidArgument)
	}
	*p = append((*p)[:0], data...)
	return nil
}

// JSON is codec id 5, for programs that have no schema compiler.
var JSON Codec = jsonCodec{}

type jsonCodec struct{}

func (jsonCodec) ID() uint8                          { return CodecJSON }
func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(d []byte, dest any) error { return json.Unmarshal(d, dest) }
