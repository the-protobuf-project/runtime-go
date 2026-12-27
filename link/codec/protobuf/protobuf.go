package protobuf

import (
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/the-protobuf-project/runtime-go/link"
)

// DefaultMaxSize is the largest message the codec encodes or decodes unless
// [WithMaxSize] says otherwise: the largest payload of Link, 65535 bytes.
const DefaultMaxSize = 65535

// Option changes one setting of a codec made by [New].
type Option func(*codec)

// Codec is the codec with the defaults: not deterministic, bounded at [DefaultMaxSize].
// It is what the skeleton exported and what most programs pass to link.WithCodecs.
var Codec link.Codec = New()

// WithDeterministic makes Marshal write the same bytes for the same message, by
// sorting map entries. It costs time and is off by default; Go does not promise
// this output across versions of the library, only within one build.
func WithDeterministic() Option { return func(c *codec) { c.deterministic = true } }

// WithMaxSize bounds the size of a message in bytes, for both directions.
func WithMaxSize(n int) Option { return func(c *codec) { c.max = n } }

// codec is the Link codec of protobuf messages, id 1. It is safe for concurrent use.
type codec struct {
	deterministic bool
	max           int
}

// New returns a codec with the options applied; [Codec] is New().
func New(opts ...Option) link.Codec {
	c := &codec{max: DefaultMaxSize}
	for _, o := range opts {
		o(c)
	}
	return c
}

// ID is the codec id of protobuf on the wire: 1.
func (*codec) ID() uint8 { return link.CodecProtobuf }

// Marshal encodes v, which is a [proto.Message]; any other type is
// [link.ErrInvalidArgument], a message above the size bound [link.ErrTooLarge].
func (c *codec) Marshal(v any) ([]byte, error) {
	m, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%w: protobuf codec encodes a proto.Message, not %T", link.ErrInvalidArgument, v)
	}
	if n := proto.Size(m); n > c.max {
		return nil, fmt.Errorf("%w: message of %d bytes, bound %d", link.ErrTooLarge, n, c.max)
	}
	b, err := proto.MarshalOptions{Deterministic: c.deterministic}.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", link.ErrInvalidArgument, err)
	}
	return b, nil
}

// Unmarshal decodes data into dest: a [proto.Message], or a pointer to a
// variable of a message pointer type, which is allocated when nil (what the typed
// functions of package link pass). A parse failure is [link.ErrInvalidArgument].
func (c *codec) Unmarshal(data []byte, dest any) error {
	if len(data) > c.max {
		return fmt.Errorf("%w: payload of %d bytes, bound %d", link.ErrTooLarge, len(data), c.max)
	}
	m, err := target(dest)
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(data, m); err != nil {
		return fmt.Errorf("%w: %w", link.ErrInvalidArgument, err)
	}
	return nil
}

var messageType = reflect.TypeFor[proto.Message]()

// target finds the message to decode into.
func target(dest any) (proto.Message, error) {
	rv := reflect.ValueOf(dest)
	if m, ok := dest.(proto.Message); ok && rv.Kind() == reflect.Pointer && !rv.IsNil() {
		return m, nil
	}
	if rv.Kind() == reflect.Pointer && !rv.IsNil() && rv.Type().Elem().Implements(messageType) &&
		rv.Type().Elem().Kind() == reflect.Pointer {
		if rv.Elem().IsNil() {
			rv.Elem().Set(reflect.New(rv.Type().Elem().Elem()))
		}
		return rv.Elem().Interface().(proto.Message), nil
	}
	return nil, fmt.Errorf("%w: protobuf codec decodes into a non-nil proto.Message or a pointer to one, not %T",
		link.ErrInvalidArgument, dest)
}
