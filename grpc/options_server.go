package grpc

import (
	"context"
	"crypto/tls"
	"io/fs"
	"net/http"
	"time"

	"github.com/the-protobuf-project/runtime-go/agents/a2a"
	"github.com/the-protobuf-project/runtime-go/agents/mcp"
	"github.com/the-protobuf-project/runtime-go/grpc/shared"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

// WithGRPCServers returns a server Option that registers one or more gRPC
// services. These registration functions are called during server startup.
func WithGRPCServers(services ...GRPCServiceFunc) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithGRPCServers: appending %d gRPC service func(s)", len(services))
		s.grpcServiceFuncs = append(s.grpcServiceFuncs, services...)
	}
}

// WithHTTPGateways returns a server Option that registers one or more HTTP
// gateway handlers. These handlers proxy RESTful JSON requests to their
// corresponding gRPC services.
func WithHTTPGateways(services ...HTTPServiceFunc) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithHTTPGateways: appending %d HTTP gateway func(s)", len(services))
		s.httpServiceFuncs = append(s.httpServiceFuncs, services...)
	}
}

// WithUnaryInterceptors returns a server Option that installs one or more
// unary server interceptors on the gRPC server, chained in the order given
// (after the built-in OpenTelemetry stats handler). Use it for cross-cutting
// request middleware such as protovalidate request validation or auth.
func WithUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithUnaryInterceptors: appending %d unary interceptor(s)", len(interceptors))
		s.unaryInts = append(s.unaryInts, interceptors...)
	}
}

// WithRESTSnakeCase returns a server Option that makes the HTTP/REST gateway
// emit and accept snake_case JSON field names (proto field names) instead of
// the default camelCase. This matches the field naming used by the MCP layer.
func WithRESTSnakeCase() Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithRESTSnakeCase: enabling snake_case JSON field names")
		s.restMarshal.UseProtoNames = true
	}
}

// WithRESTMarshaler returns a server Option that fully overrides the protojson
// marshal and unmarshal options used by the HTTP/REST gateway, for callers that
// need finer control than WithRESTSnakeCase (e.g. toggling EmitUnpopulated).
func WithRESTMarshaler(marshal protojson.MarshalOptions, unmarshal protojson.UnmarshalOptions) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithRESTMarshaler: overriding gateway codec (EmitUnpopulated=%t, UseProtoNames=%t, DiscardUnknown=%t)",
			marshal.EmitUnpopulated, marshal.UseProtoNames, unmarshal.DiscardUnknown)
		s.restMarshal = marshal
		s.restUnmarshal = unmarshal
	}
}

// WithMCPServices returns a server Option that registers one or more MCP
// service functions. They share the MCP port, each mounted at its own
// proto-derived base path; [WithMCPEndpoint] also serves them as one.
func WithMCPServices(services ...MCPServiceFunc) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithMCPServices: appending %d MCP service func(s)", len(services))
		s.mcpServiceFuncs = append(s.mcpServiceFuncs, services...)
	}
}

// WithMCPEndpoint serves every service registered with [WithMCPServices]
// together, as ONE MCP server at path ("/mcp" when empty) on the MCP port, so
// an agent connects once and sees every service's tools. The server reports
// the options' ServiceName and Version, and their Description as its
// instructions.
//
// Two services declaring the same tool, prompt, resource or resource template
// make Start fail with an error naming each clash. Each service keeps answering
// at its own proto-derived base path too, so clients can move over before
// [WithoutMCPServicePaths] retires those paths.
func WithMCPEndpoint(path string) Option {
	return func(s *HybridServer) {
		if path == "" {
			path = mcp.DefaultBasePath
		}
		shared.Telemetry().Logger.Debugf("WithMCPEndpoint: serving every MCP service at %s", path)
		s.mcpEndpoint = path
	}
}

// WithoutMCPServicePaths stops mounting each MCP service at its own
// proto-derived base path. With [WithMCPEndpoint] the combined endpoint is then
// the server's only MCP surface; without it, no MCP is served.
func WithoutMCPServicePaths() Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithoutMCPServicePaths: per-service MCP paths disabled")
		s.mcpNoServicePath = true
	}
}

// WithStatelessMCP serves MCP over streamable HTTP without sessions, at the
// [WithMCPEndpoint] path and each service's own path alike. Every request is
// self-contained and no Mcp-Session-Id is issued, so any replica behind a load
// balancer answers any request without sticky routing.
//
// It gives up what needs a session: server-to-client requests (elicitation,
// sampling, roots) fail, the standalone GET stream and DELETE answer 405, and
// no state or event resumption outlives a request. Progress notifications sent
// while a call runs still arrive. Stdio and SSE are unaffected.
func WithStatelessMCP() Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithStatelessMCP: MCP streamable HTTP serves without sessions")
		s.mcpStateless = true
	}
}

// WithA2AServices returns a server Option that registers one or more
// Agent2Agent service functions. Each is started in its own goroutine with a
// config the server builds: the HTTP transports share one listener on
// opts.A2A.Port, and the gRPC transport registers on the server's own gRPC port
// alongside every other service.
//
// This is the registration a generated ServeFooA2A uses. For a hand-written
// agent, [WithA2AAgent] is the shorter form.
func WithA2AServices(services ...A2AServiceFunc) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithA2AServices: appending %d A2A service func(s)", len(services))
		s.a2aServiceFuncs = append(s.a2aServiceFuncs, services...)
	}
}

// WithA2AAgent returns a server Option that serves agent over Agent2Agent,
// advertising skills on its agent card.
//
// The agent's identity — name, description, version — comes from the server's
// own options rather than being restated here, so the card and the service
// cannot disagree about what this process is.
//
//	srv := grpc.NewHybridServer(opts, grpc.WithA2AAgent(
//	    a2a.TextAgent(func(ctx context.Context, text string) (string, error) {
//	        return "you said: " + text, nil
//	    }),
//	    grpc.A2ASkill{ID: "echo", Name: "Echo", Description: "Repeats the input"},
//	))
func WithA2AAgent(agent A2AAgent, skills ...A2ASkill) Option {
	return WithA2AServices(func(ctx context.Context, cfg *A2AServerConfig) error {
		cfg.Skills = skills
		return a2a.StartServer(ctx, cfg, agent)
	})
}

// WithCertificates returns a server Option that loads a TLS certificate and
// key from the specified files. This enables TLS for both gRPC and HTTP servers.
// The function will panic if the certificate files cannot be loaded.
func WithCertificates(certFile, keyFile string) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithCertificates: loading cert=%s key=%s", certFile, keyFile)
		cert := mustLoadCertificate(certFile, keyFile)
		s.cert = &cert
		shared.Telemetry().Logger.Debugf("WithCertificates: certificate loaded successfully")
	}
}

// WithHTTP3Certificate gives the experimental HTTP/3 listener a certificate of
// its own and leaves the gRPC and HTTP/1.1 ports as they are: plaintext
// unless [WithCertificates] is given too, in which case HTTP/3 serves this
// certificate and the TCP ports serve theirs.
//
// QUIC has no plaintext form, so this is how a server keeps cleartext TCP
// listeners (a dashboard on http://, plaintext gRPC clients) and still serves
// HTTP/3. The certificate is held in memory: load one with
// [tls.LoadX509KeyPair], or make a self-signed one at startup for local use.
func WithHTTP3Certificate(cert tls.Certificate) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithHTTP3Certificate: HTTP/3 gets a certificate of its own")
		s.http3Cert = &cert
	}
}

// WithGrafanaFS registers an fs.FS (typically an embed.FS) whose dir directory
// is scanned for *.json Grafana dashboard files at server startup. Every JSON
// file found is parsed and loaded into the MemoryDashboardStore automatically.
//
// Typical usage:
//
//	//go:embed all:.grafana
//	var dashboardFiles embed.FS
//
//	server := grpc.NewHybridServer(opts, ...)
//	server.WithGrafanaFS(dashboardFiles, ".grafana")
func (s *HybridServer) WithGrafanaFS(fsys fs.FS, dir string) *HybridServer {
	shared.Telemetry().Logger.Debugf("WithGrafanaFS: registering dashboard FS, dir=%q", dir)
	s.dashboardFS = fsys
	s.dashboardFSDir = dir
	return s
}

// WithHTTPHandler serves h instead of the grpc-gateway mux on the HTTP/1.1 and HTTP/3
// listeners.
//
// It is the seam for a generated HTTP/JSON layer — the route table
// [github.com/the-protobuf-project/http] emits is an http.Handler, so it mounts here — and for
// any other handler a caller would rather serve. GET /health is kept alongside it, because a
// caller replacing the gateway should not have to remember to re-add the endpoint a load
// balancer probes.
//
// Handlers registered with [WithHTTPGateways] are not served while this is set: the two are
// alternative HTTP layers over the same gRPC services, and running both would leave which one
// answered a path depending on registration order. A caller wanting both composes them and
// passes the result here.
//
//	srv := grpc.NewHybridServer(opts,
//	    grpc.WithHTTPHandler(transcode.New(routes.Table, codecs, dispatcher, "example.com")),
//	)
func WithHTTPHandler(h http.Handler) Option {
	return func(s *HybridServer) {
		shared.Telemetry().Logger.Debugf("WithHTTPHandler: serving a caller-supplied HTTP handler")
		s.httpHandler = h
	}
}

// WithShutdownTimeout bounds how long Stop waits for in-flight requests: the
// HTTP gateways drain first, then the gRPC server, both within d. Requests
// still running when d runs out are cut off. The default is 20 s; d <= 0
// keeps it.
func WithShutdownTimeout(d time.Duration) Option {
	return func(s *HybridServer) {
		if d <= 0 {
			return
		}
		shared.Telemetry().Logger.Debugf("WithShutdownTimeout: Stop drains for at most %s", d)
		s.shutdownTimeout = d
	}
}
