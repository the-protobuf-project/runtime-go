// Package grpc serves one service over gRPC, a REST gateway, MCP and A2A from a
// single server.
//
// [HybridServer] speaks gRPC, the HTTP/1.1 JSON gateway (via grpc-gateway),
// optional HTTP/3 (QUIC), an MCP (Model Context Protocol) endpoint and an A2A
// (Agent2Agent) endpoint, all sharing the same port and TLS configuration.
//
// # Overview
//
// Create a server with [NewHybridServer], register gRPC and HTTP gateway
// handlers, then call [HybridServer.Start]. The server blocks until a SIGINT
// or SIGTERM signal is received, then drains connections and exits cleanly:
//
//	srv := grpc.NewHybridServer(options.Options{
//	    ServiceName: "my-service",
//	    Environment: options.Production,
//	    GRPC:        options.Endpoint{Host: "0.0.0.0", Port: 50051},
//	    HTTP:        options.Endpoint{Host: "0.0.0.0", Port: 8080},
//	})
//
//	srv.RegisterGRPC(func(s *grpc.Server) {
//	    pb.RegisterGreeterServer(s, &myGreeter{})
//	})
//	srv.RegisterHTTP(func(mux *runtime.ServeMux, endpoint string, opts []grpc.DialOption) error {
//	    return pb.RegisterGreeterHandlerFromEndpoint(ctx, mux, endpoint, opts)
//	})
//
//	srv.Start() // blocks until signal
//
// # Connect
//
// [WithConnect] serves the Connect protocol on the HTTP port, beside the
// REST gateway, so a Connect client (connect-go, connect-es, the TypeScript
// runtime's connectTransport) reaches every method, with or
// without a google.api.http binding:
//
//	srv := grpc.NewHybridServer(opts, grpc.WithConnect())
//	// POST /pkg.v1.Service/Method, Content-Type: application/proto or application/json
//
// Every call shape is served. Unary calls use application/proto or
// application/json; server-streaming, client-streaming and bidi calls use
// application/connect+proto or application/connect+json, each message in an
// envelope, ending with Connect's end-stream envelope. Bidi needs a
// full-duplex connection, which the HTTP port's HTTP/2 (TLS or cleartext)
// and HTTP/3 give it.
//
// Calls go through the server's own gRPC services in-process, so interceptors,
// validation and telemetry apply. Errors use Connect's JSON error body, with
// google.rpc.Status details as base64 protobuf.
//
// # TLS
//
// [WithCertificates] loads a certificate and key from files and makes the
// gRPC, HTTP and HTTP/3 listeners all TLS, sharing those credentials.
// [WithHTTP3Certificate] gives HTTP/3 a certificate of its own and leaves the
// gRPC and HTTP ports as they are, plaintext unless WithCertificates is given
// too.
//
// # OpenTelemetry
//
// When [options.Options.OTel] is non-nil, the server registers gRPC
// interceptors that emit trace spans and metrics for every RPC. The exporter
// endpoint is configured through the OTel options; the server name in spans
// comes from ServiceName.
//
// # Health checking and reflection
//
// The gRPC health service (grpc.health.v1) and server reflection are
// registered automatically. A /healthz HTTP endpoint is also added on the
// HTTP mux. The health service reports the server as SERVING; set a status for
// the server or for any one service with [HybridServer.SetServingStatus]:
//
//	srv.SetServingStatus("fleet.v1.RobotTaskService", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
//
// # MCP (Model Context Protocol)
//
// Set [options.Options.MCP] to enable an HTTP-based MCP endpoint alongside
// the gateway. This is experimental and subject to change.
//
// # A2A (Agent2Agent)
//
// Set [options.Options.EnableA2A] and register an agent with [WithA2AAgent] to
// serve one alongside everything else:
//
//	srv := grpc.NewHybridServer(opts, grpc.WithA2AAgent(
//	    a2a.TextAgent(func(ctx context.Context, text string) (string, error) {
//	        return "you said: " + text, nil
//	    }),
//	    grpc.A2ASkill{ID: "echo", Name: "Echo", Description: "Repeats the input"},
//	))
//
// Which transports it answers on is [options.A2AOptions.Transports]. The
// JSON-RPC and REST bindings share one listener on [options.A2AOptions.Port],
// with the public agent card at /.well-known/agent-card.json. The gRPC binding
// is different in kind: it registers on this server's own gRPC port, so an
// agent is a service among the others and runs through the same interceptor
// chain. That is also why A2A services mount during gRPC setup rather than
// after it — gRPC refuses a registration once it is serving.
//
// The agent's identity on its card comes from the server's own ServiceName,
// Description and Version, so the card cannot disagree with the service.
// See [github.com/the-protobuf-project/runtime-go/agents/a2a] for the runtime
// and [WithA2AServices] for the generated-entrypoint form.
//
// # CORS
//
// [WithCORS] lets browser clients on other origins call the HTTP listeners:
//
//	srv := grpc.NewHybridServer(opts, grpc.WithCORS(grpc.CORSPolicy{
//	    AllowedOrigins: []string{"https://app.example.com"},
//	}))
//
// Preflights are answered before any handler runs, and an invalid policy (no
// origins, or "*" with credentials) makes Start fail. [CORS] is the same
// middleware for a caller composing its own handler.
//
// # HTTP/3 (QUIC) — experimental
//
// Set [options.Options.ExperimentalHttp3] to serve the HTTP handler over
// HTTP/3 on UDP at the HTTP port + 1. QUIC needs a certificate:
// [WithHTTP3Certificate] for HTTP/3 alone, or [WithCertificates] for every
// port. When the HTTP port is TLS too, its responses carry an Alt-Svc header
// naming the HTTP/3 port, so clients that speak HTTP/3 move to it. HTTP/3 is
// compiled into every build, whatever the tags below.
//
// # Startup banner and the runtime_plainbanner build tag
//
// [HybridServer.Start] prints a startup banner: the service name as ASCII art,
// the version, environment and build, and a table of every listener. A
// size-sensitive release binary can build with the runtime_plainbanner tag:
//
//	go build -tags runtime_plainbanner ./cmd/server
//
// The banner then prints the same facts as plain aligned text from the
// standard library, and go-figure, tablewriter and fatih/color are no longer
// linked, about 2.2 MB less in a stripped binary. Without the tag the banner
// is unchanged.
package grpc
