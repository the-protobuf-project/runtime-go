package baseline

import (
	"context"
	"net"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// benchServer is the server interface of the one method of the Bench service that the baseline calls.
type benchServer interface {
	EchoData(context.Context, *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error)
}

// grpcImpl serves EchoData.
type grpcImpl struct{}

func (grpcImpl) EchoData(_ context.Context, q *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error) {
	return echo(q), nil
}

// grpcDesc is the description of the service as protoc-gen-go-grpc writes it for the unary method EchoData, written by hand
// (the other three methods are not part of the baseline).
var grpcDesc = grpc.ServiceDesc{
	ServiceName: Service,
	HandlerType: (*benchServer)(nil),
	Methods: []grpc.MethodDesc{{MethodName: "EchoData", Handler: func(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		in := new(benchv1.EchoDataRequest)
		if err := dec(in); err != nil {
			return nil, err
		}
		return srv.(benchServer).EchoData(ctx, in)
	}}},
	Metadata: "tpp/bench/v1/bench.proto",
}

// GRPC opens a gRPC server and a client on 127.0.0.1 in this process, over HTTP/2 without TLS and one connection, and returns
// the session whose operation is one EchoData call with n data bytes. One call is made first so that the connection is up.
func GRPC(ctx context.Context, n int) (*runner.Session, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	srv := grpc.NewServer()
	srv.RegisterService(&grpcDesc, grpcImpl{})
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Stop()
		return nil, err
	}
	closer := func() { _ = conn.Close(); srv.Stop() }
	call := func(ctx context.Context, q *benchv1.EchoDataRequest) (*benchv1.EchoDataResponse, error) {
		r := new(benchv1.EchoDataResponse)
		return r, conn.Invoke(ctx, Procedure, q, r)
	}
	s := session(call, n, closer)
	if _, err := s.Op(ctx); err != nil {
		closer()
		return nil, err
	}
	return s, nil
}
