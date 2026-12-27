package protobuf_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/codec/protobuf"
)

func TestID(t *testing.T) {
	if protobuf.New().ID() != link.CodecProtobuf || link.CodecProtobuf != 1 {
		t.Fatal("protobuf is codec id 1")
	}
}

func TestRoundTripWellKnownTypes(t *testing.T) {
	c := protobuf.New()
	in := durationpb.New(90 * time.Second)
	b, err := c.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out durationpb.Duration
	if err := c.Unmarshal(b, &out); err != nil || !proto.Equal(in, &out) {
		t.Fatalf("direct: %v %v", &out, err)
	}
	var ptr *durationpb.Duration // the shape the typed functions pass: a pointer to the variable
	if err := c.Unmarshal(b, &ptr); err != nil || !proto.Equal(in, ptr) {
		t.Fatalf("through a nil pointer: %v %v", ptr, err)
	}
	again := durationpb.New(time.Second)
	keep := again
	if err := c.Unmarshal(b, &again); err != nil || again != keep || !proto.Equal(in, again) {
		t.Fatalf("a non-nil pointer is decoded into, not replaced: %v %v", again, err)
	}
}

func TestEmptyMessageIsAnEmptyPayload(t *testing.T) {
	c := protobuf.New()
	b, err := c.Marshal(&emptypb.Empty{})
	if err != nil || len(b) != 0 {
		t.Fatalf("got %x, %v", b, err)
	}
	var e *emptypb.Empty
	if err := c.Unmarshal(nil, &e); err != nil || e == nil {
		t.Fatalf("got %v, %v", e, err)
	}
	s, _ := c.Marshal(wrapperspb.String(""))
	var w *wrapperspb.StringValue
	if err := c.Unmarshal(s, &w); err != nil || w.GetValue() != "" {
		t.Fatal(err)
	}
}

func TestWrongTypesAreInvalidArgument(t *testing.T) {
	c := protobuf.New()
	for _, v := range []any{"text", 7, []byte{1}, struct{}{}} {
		if _, err := c.Marshal(v); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("Marshal(%T): %v", v, err)
		}
	}
	for _, d := range []any{nil, "x", new(int), new(*int), (*durationpb.Duration)(nil), durationpb.Duration{}} {
		if err := c.Unmarshal(nil, d); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("Unmarshal into %T: %v", d, err)
		}
	}
}

func TestGarbageIsInvalidArgument(t *testing.T) {
	var w *wrapperspb.StringValue
	for _, b := range [][]byte{{0xff}, {0x0a, 0x05, 'a'}, {0x08}} {
		if err := protobuf.New().Unmarshal(b, &w); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("%x: %v", b, err)
		}
	}
}

func TestSizeBoundBothWays(t *testing.T) {
	c := protobuf.New(protobuf.WithMaxSize(10))
	if _, err := c.Marshal(wrapperspb.String("0123456789")); !errors.Is(err, link.ErrTooLarge) {
		t.Fatalf("encode: %v", err)
	}
	b, err := c.Marshal(wrapperspb.String("01234567"))
	if err != nil || len(b) != 10 {
		t.Fatalf("at the bound: %x %v", b, err)
	}
	var w *wrapperspb.StringValue
	if err := protobuf.New().Unmarshal(bytes.Repeat([]byte{0}, 65536), &w); !errors.Is(err, link.ErrTooLarge) {
		t.Fatalf("decode above the default bound: %v", err)
	}
	if err := c.Unmarshal(bytes.Repeat([]byte{0}, 11), &w); !errors.Is(err, link.ErrTooLarge) {
		t.Fatalf("decode above a small bound: %v", err)
	}
}

func TestDeterministicIsOptIn(t *testing.T) {
	fields := map[string]any{}
	for i := range 40 {
		fields[fmt.Sprintf("key%02d", i)] = float64(i)
	}
	s, err := structpb.NewStruct(fields)
	if err != nil {
		t.Fatal(err)
	}
	det := protobuf.New(protobuf.WithDeterministic())
	first, err := det.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if b, _ := det.Marshal(s); !bytes.Equal(b, first) {
			t.Fatal("deterministic marshal changed between calls")
		}
	}
	b, _ := protobuf.New().Marshal(s)
	var back structpb.Struct
	if err := protobuf.New().Unmarshal(b, &back); err != nil || !proto.Equal(s, &back) {
		t.Fatalf("the default codec round-trips too: %v", err)
	}
}
