package cells

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/clock"
	host "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/host/tpp/bench/v1/link"
	"google.golang.org/protobuf/proto"
)

// FeedGen is the operation of feed.N at the generated layer: one server stream of Items items, each checked
// for its sequence number and its length; the stream must then end with io.EOF. It returns the time to the first item.
func FeedGen(l link.Link, n int) func(context.Context) (time.Duration, error) {
	svc := host.UseBench(l)
	return func(ctx context.Context) (time.Duration, error) {
		t0 := clock.Now()
		st, err := svc.FeedItems.Call(ctx, &benchv1.FeedItemsRequest{Count: Items, DataLen: int32(n)})
		if err != nil {
			return noTime, err
		}
		defer st.Close()
		var first time.Duration
		for i := 0; i < Items; i++ {
			r, err := st.Recv(ctx)
			if err != nil {
				return noTime, fmt.Errorf("item %d: %w", i, err)
			}
			if i == 0 {
				first = t0.Since()
			}
			if r.GetSeq() != int32(i) || len(r.GetData()) != n {
				return noTime, fmt.Errorf("item %d: %w", i, ErrReply)
			}
		}
		if _, err := st.Recv(ctx); !errors.Is(err, io.EOF) {
			return noTime, fmt.Errorf("the end of the stream: %w", errors.Join(ErrReply, err))
		}
		return first, nil
	}
}

// FeedRaw is the operation of feed.N at the raw layer: the request is bytes encoded once, the items are read as bytes.
func FeedRaw(l link.Link, n int) func(context.Context) (time.Duration, error) {
	req, err := proto.Marshal(&benchv1.FeedItemsRequest{Count: Items, DataLen: int32(n)})
	if err != nil {
		panic(err)
	}
	return func(ctx context.Context) (time.Duration, error) {
		t0 := clock.Now()
		st, err := l.OpenStream(ctx, feedMethod, req)
		if err != nil {
			return noTime, err
		}
		defer st.Close()
		var first time.Duration
		for i := 0; i < Items; i++ {
			var b []byte
			if err := st.Recv(ctx, &b); err != nil {
				return noTime, fmt.Errorf("item %d: %w", i, err)
			}
			if i == 0 {
				first = t0.Since()
			}
			if seq, dl, err := ParseItem(b); err != nil || seq != int32(i) || dl != n {
				return noTime, fmt.Errorf("item %d: %w", i, ErrReply)
			}
		}
		var b []byte
		if err := st.Recv(ctx, &b); !errors.Is(err, io.EOF) {
			return noTime, fmt.Errorf("the end of the stream: %w", errors.Join(ErrReply, err))
		}
		return first, nil
	}
}

// SinkGen is the operation of sink.N at the generated layer: Items items are sent, and the reply must say
// that all arrived and how many data bytes they held.
func SinkGen(l link.Link, n int) func(context.Context) (time.Duration, error) {
	svc, data := host.UseBench(l), fill(n)
	return func(ctx context.Context) (time.Duration, error) {
		cs, err := svc.SinkItems.Call(ctx)
		if err != nil {
			return noTime, err
		}
		defer cs.Close()
		for i := 0; i < Items; i++ {
			if err := cs.Send(ctx, &benchv1.SinkItemsRequest{Seq: int32(i), Data: data}); err != nil {
				return noTime, fmt.Errorf("item %d: %w", i, err)
			}
		}
		r, err := cs.CloseAndRecv(ctx)
		if err != nil {
			return noTime, err
		}
		if r.GetCount() != Items || r.GetBytes() != int64(Items*n) {
			return noTime, fmt.Errorf("sink.%d: count %d, bytes %d: %w", n, r.GetCount(), r.GetBytes(), ErrReply)
		}
		return noTime, nil
	}
}

// SinkRaw is the operation of sink.N at the raw layer: the items are bytes encoded once, before the clock starts.
func SinkRaw(l link.Link, n int) func(context.Context) (time.Duration, error) {
	items := ItemBytes(Items, n)
	return func(ctx context.Context) (time.Duration, error) {
		st, err := l.OpenStream(ctx, sinkMethod, nil)
		if err != nil {
			return noTime, err
		}
		defer st.Close()
		for i, b := range items {
			if err := st.Send(ctx, b); err != nil {
				return noTime, fmt.Errorf("item %d: %w", i, err)
			}
		}
		if err := st.CloseSend(ctx); err != nil {
			return noTime, err
		}
		var reply []byte
		if err := st.Result(ctx, &reply); err != nil {
			return noTime, err
		}
		count, total, err := ParseSinkResponse(reply)
		if err != nil || count != Items || total != int64(Items*n) {
			return noTime, fmt.Errorf("sink.%d: count %d, bytes %d: %w", n, count, total, ErrReply)
		}
		return noTime, nil
	}
}
