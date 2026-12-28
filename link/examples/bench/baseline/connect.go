package baseline

import (
	"context"
	"net"
	"net/http"

	"connectrpc.com/connect"
	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// h2c returns the protocols of HTTP/2 without TLS: the server also takes HTTP/1, the client speaks HTTP/2 only (prior knowledge).
func h2c(server bool) *http.Protocols {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	p.SetHTTP1(server)
	return &p
}

// Connect opens a Connect server and client on 127.0.0.1 in this process, over HTTP/2 without TLS and one connection, and returns
// the session whose operation is one EchoData call with n data bytes. The handler and the client are made with connect.NewUnaryHandler
// and connect.NewClient, written by hand: no generated code is used. One call is made first so that the connection is up.
func Connect(ctx context.Context, n int) (*runner.Session, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle(Procedure, connect.NewUnaryHandler(Procedure, func(_ context.Context, q *connect.Request[benchv1.EchoDataRequest]) (*connect.Response[benchv1.EchoDataResponse], error) {
		return connect.NewResponse(echo(q.Msg)), nil
	}))
	srv := &http.Server{Handler: mux, Protocols: h2c(true)}
	go func() { _ = srv.Serve(lis) }()
	tr := &http.Transport{Protocols: h2c(false), MaxConnsPerHost: 1}
	client := connect.NewClient[benchv1.EchoDataRequest, benchv1.EchoDataResponse](&http.Client{Transport: tr}, "http://"+lis.Addr().String()+Procedure)
	closer := func() { tr.CloseIdleConnections(); _ = srv.Close() }
	call := func(ctx context.Context, q *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error) {
		r, err := client.CallUnary(ctx, connect.NewRequest(q))
		if err != nil {
			return nil, err
		}
		return r.Msg, nil
	}
	s := session(call, n, closer)
	if _, err := s.Op(ctx); err != nil {
		closer()
		return nil, err
	}
	return s, nil
}
