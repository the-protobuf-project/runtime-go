package link_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// One channel carries two streams, one from each side. The ITEM of the first has
// no credit left, so it waits in the layer; the RITEM of the second has credit and
// must not wait behind it. Before the fix a send that waited for credit held every
// later send of its channel, and two such streams waited for each other for ever.
func TestAStreamWithoutCreditDoesNotHoldAnotherStreamOfItsChannel(t *testing.T) {
	p := newJSONPair(t)
	first, second := link.Method{ID: 44, Channel: 2}, link.Method{ID: 45, Channel: 2}
	hold := make(chan struct{})
	defer close(hold)
	stopB, err := link.ServeBidiStream(p.b, first, func(c context.Context, _ *link.Receiver[item], _ *link.Sender[item]) error {
		select { // takes no item: the credit of the caller runs out
		case <-hold:
		case <-c.Done():
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stopB()
	stopA, err := link.ServeBidiStream(p.a, second, func(c context.Context, _ *link.Receiver[item], out *link.Sender[item]) error {
		if serr := out.Send(c, item{7}); serr != nil {
			return serr
		}
		<-hold
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stopA()
	s1, err := link.OpenBidiStream[item, item](ctx(t), p.a, first)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	blocked := make(chan error, 1)
	go func() {
		for i := 0; ; i++ { // the fifth item has no credit: the window is 4
			if serr := s1.Send(ctx(t), item{i}); serr != nil {
				blocked <- serr
				return
			}
		}
	}()
	time.Sleep(200 * time.Millisecond)
	s2, err := link.OpenBidiStream[item, item](ctx(t), p.b, second)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if got, err := s2.Recv(c); err != nil || got.N != 7 {
		t.Fatalf("the item of the second stream: %+v, %v (the first stream, without credit, holds the channel)", got, err)
	}
	select {
	case err := <-blocked:
		t.Fatalf("the sender of the first stream ended: %v", err)
	default:
	}
}
