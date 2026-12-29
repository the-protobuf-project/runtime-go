package link_test

import (
	"context"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
)

// TestAnAnswerBeforeTheEndOfTheRequestsIsKept: a server that has heard enough answers OK while the caller still sends. The caller
// gets that answer, whether it notices at a Send or at CloseAndRecv.
func TestAnAnswerBeforeTheEndOfTheRequestsIsKept(t *testing.T) {
	p := newJSONPair(t)
	stop, err := link.ServeClientStream(p.b, stream, func(c context.Context, in *link.Receiver[item]) (item, error) {
		v, err := in.Recv(c)
		return item{v.N + 1}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	s, err := link.OpenClientStream[item, item](ctx(t), p.a, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	for err == nil { // until the call is over
		err = s.Send(ctx(t), item{41})
	}
	if got, err := s.CloseAndRecv(ctx(t)); err != nil || got.N != 42 {
		t.Fatalf("got %+v, %v; want 42", got, err)
	}
}
