package protobuf_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/codec/protobuf"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func open(t *testing.T, ca, cb link.Codec) (a, b link.Link) {
	t.Helper()
	w := memory.NewWire()
	t.Cleanup(func() { _ = w.Close() })
	mk := func(e *memory.End, c link.Codec) link.Link {
		cfg := link.NewConfig(link.WithNames(link.Names{Count: 10}, 0), link.WithCodecs(c))
		l, err := memory.Connect(context.Background(), e, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	a, b = mk(w.A(), ca), mk(w.B(), cb)
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(c); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

var m = link.Method{ID: 32, Channel: 1}

func TestTypedCallAndPublishWithWellKnownTypes(t *testing.T) {
	a, b := open(t, protobuf.Codec, protobuf.Codec)
	stop, err := link.Serve(b, m, func(_ context.Context, q *wrapperspb.StringValue) (*durationpb.Duration, error) {
		return durationpb.New(time.Duration(len(q.GetValue())) * time.Second), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	got, err := link.Call[*wrapperspb.StringValue, *durationpb.Duration](ctx(t), a, m, wrapperspb.String("abc"))
	if err != nil || got.AsDuration() != 3*time.Second {
		t.Fatalf("got %v, %v", got, err)
	}
	topic := link.Topic{ID: 33, Channel: 2, Acknowledged: true}
	sub, err := link.Subscribe[*wrapperspb.Int64Value](ctx(t), b, topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := link.Publish(ctx(t), a, topic, wrapperspb.Int64(-7)); err != nil {
		t.Fatal(err)
	}
	if v := <-sub; v.GetValue() != -7 {
		t.Fatalf("got %v", v)
	}
	// An empty message is an empty payload and a reply with nothing in it.
	e := link.Method{ID: 34, Channel: 1}
	stop2, _ := link.Serve(b, e, func(context.Context, *emptypb.Empty) (*emptypb.Empty, error) { return &emptypb.Empty{}, nil })
	defer stop2()
	if r, err := link.Call[*emptypb.Empty, *emptypb.Empty](ctx(t), a, e, &emptypb.Empty{}); err != nil || r == nil {
		t.Fatalf("got %v, %v", r, err)
	}
}

// garbage encodes any value as the one byte that no message parses from.
type garbage struct{}

func (garbage) ID() uint8                   { return link.CodecProtobuf }
func (garbage) Marshal(any) ([]byte, error) { return []byte{0xff}, nil }
func (garbage) Unmarshal([]byte, any) error { return nil }

func TestARequestThatDoesNotDecodeIsInvalidArgumentAndTheHandlerDoesNotRun(t *testing.T) {
	a, b := open(t, garbage{}, protobuf.Codec)
	ran := make(chan struct{}, 1)
	stop, _ := link.Serve(b, m, func(context.Context, *wrapperspb.StringValue) (*emptypb.Empty, error) {
		ran <- struct{}{}
		return &emptypb.Empty{}, nil
	})
	defer stop()
	_, err := link.Call[*emptypb.Empty, *emptypb.Empty](ctx(t), a, m, &emptypb.Empty{})
	var se *link.StatusError
	if !errors.As(err, &se) || se.Code != link.CodeInvalidArgument {
		t.Fatalf("got %v", err)
	}
	select {
	case <-ran:
		t.Fatal("the handler ran")
	default:
	}
}

func TestAReplyThatDoesNotDecodeIsNotAStatus(t *testing.T) {
	a, b := open(t, protobuf.Codec, garbage{})
	stop, _ := b.Serve(m, func(context.Context, link.Request) (any, error) { return 1, nil })
	defer stop()
	_, err := link.Call[*emptypb.Empty, *wrapperspb.StringValue](ctx(t), a, m, &emptypb.Empty{})
	var se *link.StatusError
	if err == nil || errors.As(err, &se) || !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
}

func TestSubscriberSkipsWhatDoesNotDecode(t *testing.T) {
	a, b := open(t, garbage{}, protobuf.Codec)
	topic := link.Topic{ID: 33, Channel: 2, Acknowledged: true}
	sub, _ := link.Subscribe[*wrapperspb.StringValue](ctx(t), b, topic)
	err := link.Publish(ctx(t), a, topic, &emptypb.Empty{})
	var se *link.StatusError
	if !errors.As(err, &se) || se.Code != link.CodeInvalidArgument {
		t.Fatalf("the publisher got %v, want INVALID_ARGUMENT (MALFORMED)", err)
	}
	select {
	case v := <-sub:
		t.Fatalf("a message that does not decode was delivered: %v", v)
	default:
	}
}

func TestStreamOfMessages(t *testing.T) {
	a, b := open(t, protobuf.Codec, protobuf.Codec)
	stop, _ := link.ServeServerStream(b, m, func(c context.Context, q *wrapperspb.Int32Value, out *link.Sender[*wrapperspb.Int32Value]) error {
		for i := range q.GetValue() {
			if err := out.Send(c, wrapperspb.Int32(i*i)); err != nil {
				return err
			}
		}
		return nil
	})
	defer stop()
	s, err := link.CallServerStream[*wrapperspb.Int32Value, *wrapperspb.Int32Value](ctx(t), a, m, wrapperspb.Int32(12))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	i := int32(0)
	for v, err := range s.All(ctx(t)) {
		if err != nil || !proto.Equal(v, wrapperspb.Int32(i*i)) {
			t.Fatalf("item %d: %v %v", i, v, err)
		}
		i++
	}
	if i != 12 {
		t.Fatalf("got %d items", i)
	}
}
