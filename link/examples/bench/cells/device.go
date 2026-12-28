package cells

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	dev "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/device/tpp/bench/v1/link"
)

// Handled counts the operations that the handlers of this process have served: calls and stream calls.
var Handled atomic.Int64

// ErrSequence is returned by the device when the items of a client stream do not come in order.
var ErrSequence = errors.New("the items are not in sequence")

// stopAll returns one function that calls each of the given stop functions.
func stopAll(stops ...func()) func() {
	return func() {
		for _, s := range stops {
			s()
		}
	}
}

// ServeGen installs the handlers of the device at the generated layer, as docs/benchmarks-method.md section 6 says
// they behave: EchoData returns what it got, FeedItems sends the sequence 0 to count - 1, SinkItems counts the
// items and their bytes after comparing the sequence. No handler prints or logs.
func ServeGen(l link.Link) (stop func(), err error) {
	svc, zeros := dev.UseBench(l), make([]byte, 1024)
	s1, err := svc.EchoData.Serve(func(_ context.Context, q *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error) {
		Handled.Add(1)
		return &benchv1.EchoDataResponse{Data: q.GetData()}, nil
	})
	if err != nil {
		return nil, err
	}
	s2, err := svc.FeedItems.Serve(func(ctx context.Context, q *benchv1.FeedItemsRequest, out *link.Sender[*benchv1.FeedItemsResponse]) error {
		Handled.Add(1)
		n := int(q.GetDataLen())
		if n < 0 || n > len(zeros) {
			return &link.StatusError{Code: link.CodeInvalidArgument, Op: "stream"}
		}
		for i := int32(0); i < q.GetCount(); i++ {
			if err := out.Send(ctx, &benchv1.FeedItemsResponse{Seq: i, Data: zeros[:n]}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s1()
		return nil, err
	}
	s3, err := svc.SinkItems.Serve(func(ctx context.Context, in *link.Receiver[*benchv1.SinkItemsRequest]) (*benchv1.SinkItemsResponse, error) {
		var count int32
		var total int64
		Handled.Add(1)
		for {
			q, err := in.Recv(ctx)
			if errors.Is(err, io.EOF) {
				return &benchv1.SinkItemsResponse{Count: count, Bytes: total}, nil
			}
			if err != nil {
				return nil, err
			}
			if q.GetSeq() != count {
				return nil, fmt.Errorf("item %d has seq %d: %w", count, q.GetSeq(), ErrSequence)
			}
			count++
			total += int64(len(q.GetData()))
		}
	})
	if err != nil {
		s1()
		s2()
		return nil, err
	}
	return stopAll(s1, s2, s3), nil
}

// Publisher publishes the acknowledged reading of the topic PublishReading every period until ctx ends (case R); it
// returns when the loop has started, and stop waits for it to end.
func Publisher(ctx context.Context, l link.Link, period time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(period)
		defer t.Stop()
		svc := dev.UseBench(l)
		for n := int64(1); ; n++ {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			if l.State() == link.StateOpen {
				_ = svc.PublishReading.Publish(ctx, &benchv1.PublishReadingRequest{Counter: n}) // a refusal between sessions is not an error
			}
		}
	}()
	return func() { cancel(); wg.Wait() }
}
