package cells

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	host "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/host/tpp/bench/v1/link"
	"google.golang.org/protobuf/proto"
)

// ErrReply is returned when the reply of a call is not what the case requires.
var ErrReply = errors.New("the reply is not what the case requires")

// EchoGen is the operation of echo.N at the generated layer: it builds the message, calls through the
// generated API and compares the decoded reply with what was sent.
func EchoGen(l link.Link, n int) func(context.Context) (time.Duration, error) {
	svc, data := host.UseBench(l), fill(n)
	return func(ctx context.Context) (time.Duration, error) {
		r, err := svc.EchoData.Call(ctx, &benchv1.EchoDataRequest{Data: data})
		if err != nil {
			return noTime, err
		}
		if !bytes.Equal(r.GetData(), data) {
			return noTime, fmt.Errorf("echo.%d: %w", n, ErrReply)
		}
		return noTime, nil
	}
}

// RawRequest returns the encoded EchoDataRequest of n data bytes, the bytes of the raw layer; the reply of
// an echo is the same bytes, because the request and the reply have the same field.
func RawRequest(n int) []byte {
	b, err := proto.Marshal(&benchv1.EchoDataRequest{Data: fill(n)})
	if err != nil {
		panic(err) // a message of this size always encodes
	}
	return b
}

// EchoRaw is the operation of echo.N at the raw layer: link.Call on the bytes that were encoded once.
func EchoRaw(l link.Link, n int) func(context.Context) (time.Duration, error) {
	req := RawRequest(n)
	return func(ctx context.Context) (time.Duration, error) {
		r, err := link.Call[[]byte, []byte](ctx, l, echoMethod, req)
		if err != nil {
			return noTime, err
		}
		if !bytes.Equal(r, req) {
			return noTime, fmt.Errorf("echo.%d: %w", n, ErrReply)
		}
		return noTime, nil
	}
}

// Drain subscribes to the topic PublishReading of the device (case R) and reads what arrives until ctx ends,
// so that the subscription never fills; it returns when the subscription is made.
func Drain(ctx context.Context, l link.Link) error {
	ch, err := link.Subscribe[*benchv1.PublishReadingRequest](ctx, l, readTopic)
	if err != nil {
		return err
	}
	go func() {
		for range ch {
		}
	}()
	return nil
}

// DrainRaw is Drain for the raw layer, where the payloads stay bytes.
func DrainRaw(ctx context.Context, l link.Link) error {
	ch, err := l.Subscribe(ctx, readTopic)
	if err != nil {
		return err
	}
	go func() {
		for range ch {
		}
	}()
	return nil
}
