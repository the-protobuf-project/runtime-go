package cells

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
)

// ServeRaw installs the handlers of the device at the raw layer: the same ids, channels and deadlines, the payloads
// are bytes. EchoData returns the bytes it got; FeedItems reads the count and the data_len from the request and sends
// the items, which are encoded once for each pair and kept; SinkItems counts the items and their data bytes.
func ServeRaw(l link.Link) (stop func(), err error) {
	s1, err := link.Serve[[]byte, []byte](l, echoMethod, func(_ context.Context, q []byte) ([]byte, error) {
		Handled.Add(1)
		return q, nil
	})
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	cache := map[[2]int][][]byte{}
	items := func(count, n int) [][]byte {
		mu.Lock()
		defer mu.Unlock()
		k := [2]int{count, n}
		if cache[k] == nil {
			cache[k] = ItemBytes(count, n)
		}
		return cache[k]
	}
	s2, err := link.ServeServerStream[[]byte, []byte](l, feedMethod, func(ctx context.Context, q []byte, out *link.Sender[[]byte]) error {
		Handled.Add(1)
		count, n, err := ParseFeedRequest(q)
		if err != nil || count < 0 || count > 100000 || n < 0 || n > 1024 {
			return &link.StatusError{Code: link.CodeInvalidArgument, Op: "stream"}
		}
		for _, b := range items(count, n) {
			if err := out.Send(ctx, b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s1()
		return nil, err
	}
	s3, err := link.ServeClientStream[[]byte, []byte](l, sinkMethod, func(ctx context.Context, in *link.Receiver[[]byte]) ([]byte, error) {
		var count, total int64
		Handled.Add(1)
		for {
			b, err := in.Recv(ctx)
			if errors.Is(err, io.EOF) {
				return SinkResponse(count, total), nil
			}
			if err != nil {
				return nil, err
			}
			seq, n, perr := ParseItem(b)
			if perr != nil || int64(seq) != count {
				return nil, ErrSequence
			}
			count++
			total += int64(n)
		}
	})
	if err != nil {
		s1()
		s2()
		return nil, err
	}
	return stopAll(s1, s2, s3), nil
}
