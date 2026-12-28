package baseline

import (
	"bytes"
	"context"
	"fmt"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
	"github.com/the-protobuf-project/runtime-go/streams"
	smqtt "github.com/the-protobuf-project/runtime-go/streams/mqtt"
	"google.golang.org/protobuf/proto"
)

// The subjects of the plain MQTT baseline, under the prefix tpp/bench, and its stream.
const (
	toDevice   = "to-device"
	fromDevice = "from-device"
	prefix     = "tpp/bench"
)

// closeStreams closes a provider that holds connections of its own.
func closeStreams(s streams.Streams) {
	if c, ok := s.(streams.Closer); ok {
		_ = c.Close()
	}
}

// MQTTPlain connects a host and a device of this process to the broker with the MQTT provider of runtime-go (streams/mqtt: QoS 1, the
// version-1 frame of the provider round the payload) and returns the session whose operation is a plain request and reply: the host publishes
// the encoded EchoDataRequest on to-device, the device republishes the same bytes on from-device, and the host waits for them.
func MQTTPlain(ctx context.Context, broker string, n int) (*runner.Session, error) {
	open := func() (streams.Manager, streams.Streams, error) {
		s, err := smqtt.Connect(ctx, broker, smqtt.WithPrefix(prefix), smqtt.WithQoS(1))
		if err != nil {
			return nil, nil, err
		}
		if _, err := s.Create(ctx, streams.Stream{ID: "bench", Name: "bench", Subjects: []string{toDevice, fromDevice}}); err != nil {
			closeStreams(s)
			return nil, nil, err
		}
		m, err := s.Bind(ctx, "bench")
		return m, s, err
	}
	hm, hs, err := open()
	if err != nil {
		return nil, fmt.Errorf("host connection: %w", err)
	}
	dm, ds, err := open()
	if err != nil {
		closeStreams(hs)
		return nil, fmt.Errorf("device connection: %w", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	closer := func() { cancel(); closeStreams(hs); closeStreams(ds) }
	fail := func(err error) (*runner.Session, error) { closer(); return nil, err }
	in, err := dm.Subscribe(cctx, toDevice)
	if err != nil {
		return fail(err)
	}
	back, err := hm.Subscribe(cctx, fromDevice)
	if err != nil {
		return fail(err)
	}
	go func() { // the device: it publishes what it got
		for m := range in {
			if _, err := dm.Publish(cctx, fromDevice, streams.Encoded{Codec: "protobuf", Data: m.Data}); err != nil {
				return
			}
		}
	}()
	req, err := proto.Marshal(&benchv1.EchoDataRequest{Data: Data(n)})
	if err != nil {
		return fail(err)
	}
	op := func(ctx context.Context) (time.Duration, error) {
		if _, err := hm.Publish(ctx, toDevice, streams.Encoded{Codec: "protobuf", Data: req}); err != nil {
			return 0, err
		}
		select {
		case m, ok := <-back:
			if !ok || !bytes.Equal(m.Data, req) {
				return 0, fmt.Errorf("echo.%d: %w", n, ErrReply)
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		return 0, nil
	}
	s := &runner.Session{Op: op, Snap: func() runner.Snapshot { return runner.Snapshot{} }, Close: closer}
	if _, err := s.Op(ctx); err != nil {
		return fail(err)
	}
	return s, nil
}
