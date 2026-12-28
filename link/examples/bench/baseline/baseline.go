// Package baseline holds the layers of the benchmarks that are not Link (docs/benchmarks-transports.md, section 7 of the link
// repository): the same EchoData call and the same messages over gRPC and over Connect on loopback HTTP/2 without TLS, and a
// plain MQTT request and reply on two topics through the broker that the Link cells use. They give a reader the order of magnitude
// of what Link adds or replaces, on one machine; they say nothing about a real network.
package baseline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// ErrReply is returned when the reply of a baseline call is not the data that was sent.
var ErrReply = errors.New("the reply is not what was sent")

// Name of the service and the procedure, as the proto gives them (tpp.bench.v1.Bench.EchoData).
const (
	// Service is the full name of the Bench service.
	Service = "tpp.bench.v1.Bench"
	// Procedure is the path of EchoData on HTTP/2: /Service/EchoData.
	Procedure = "/" + Service + "/EchoData"
)

// Data returns the n data bytes of every message of the benchmarks, the same pattern as the Link layers.
func Data(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251 + 1)
	}
	return b
}

// session turns a call function and a close function into a runner session. The baselines have no Link counters and no byte count,
// so the snapshot is empty and says the bytes are unknown.
func session(call func(ctx context.Context, q *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error), n int, closer func()) *runner.Session {
	data := Data(n)
	op := func(ctx context.Context) (time.Duration, error) {
		r, err := call(ctx, &benchv1.EchoDataRequest{Data: data})
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(r.GetData(), data) {
			return 0, fmt.Errorf("echo.%d: %w", n, ErrReply)
		}
		return 0, nil
	}
	return &runner.Session{Op: op, Snap: func() runner.Snapshot { return runner.Snapshot{} }, Close: closer}
}

// echo is the handler of EchoData of both servers: it returns the bytes it got.
func echo(q *benchv1.EchoDataRequest) *benchv1.EchoDataResponse {
	return &benchv1.EchoDataResponse{Data: q.GetData()}
}
