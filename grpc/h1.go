package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/the-protobuf-project/runtime-go/grpc/shared"
)

// startHTTPGateway initializes and runs the HTTP reverse-proxy gateway.
// This gateway exposes registered gRPC services as RESTful JSON endpoints.
// It connects to the backend gRPC server and starts an HTTPS server if a
// TLS certificate is provided. The server is launched in a separate goroutine.
func (s *HybridServer) startHTTPGateway() error {
	httpAddr := fmt.Sprintf("%s:%d", s.opts.HTTP.Host, s.opts.HTTP.Port)
	grpcEndpoint := fmt.Sprintf("%s:%d", s.opts.GRPC.Host, s.opts.GRPC.Port)
	shared.Telemetry().Logger.Debugf("HTTP/1.1: gateway will proxy to gRPC endpoint %s", grpcEndpoint)

	// Whatever endpoint the handlers dial, their connections land on the
	// in-memory gateway listener, which outlives HTTP draining on Stop.
	dialOpts := s.inProcessDialOptions()

	shared.Telemetry().Logger.Debugf("HTTP/1.1: registering %d HTTP gateway handler(s)", len(s.httpServiceFuncs))
	for i, svc := range s.httpServiceFuncs {
		shared.Telemetry().Logger.Debugf("HTTP/1.1: registering gateway handler [%d]", i)
		if err := svc(s.mux, grpcEndpoint, dialOpts); err != nil {
			return fmt.Errorf("failed to register HTTP gateway: %w", err)
		}
	}

	shared.Telemetry().Logger.Debugf("HTTP/1.1: registering GET /health endpoint")
	if err := s.registerHealthzHandler(s.mux); err != nil {
		return fmt.Errorf("failed to register /health endpoint: %w", err)
	}

	// Bind before returning, so a taken port fails Start and Stop always has a
	// listener to close.
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", httpAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on HTTP address: %w", err)
	}

	s.httpServer = &http.Server{
		Addr:              httpAddr,
		Handler:           s.withAltSvc(s.serveHandler()),
		ReadHeaderTimeout: 30 * time.Second,
		Protocols:         httpProtocols(),
	}
	if s.cert != nil {
		shared.Telemetry().Logger.Debugf("HTTP/1.1: starting HTTPS server on %s (TLS 1.3)", httpAddr)
		s.httpServer.TLSConfig = &tls.Config{
			Certificates: []tls.Certificate{*s.cert},
			MinVersion:   tls.VersionTLS13,
		}
		go func(srv *http.Server) {
			if err := srv.ServeTLS(lis, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				shared.Telemetry().Logger.Fatalf("HTTPS server stopped: %v", err)
			}
		}(s.httpServer)
	} else {
		shared.Telemetry().Logger.Debugf("HTTP/1.1: starting HTTP server on %s (plaintext)", httpAddr)
		go func(srv *http.Server) {
			if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				shared.Telemetry().Logger.Fatalf("HTTP server stopped: %v", err)
			}
		}(s.httpServer)
	}
	return nil
}

// registerHealthzHandler adds GET /health to the grpc-gateway mux.
//
// The handler is the same one [serveHandler] mounts for a replaced gateway, so the endpoint
// answers identically whichever HTTP layer is in front of it.
func (s *HybridServer) registerHealthzHandler(gw *runtime.ServeMux) error {
	healthz := healthzHandler()
	return gw.HandlePath("GET", "/health",
		func(w http.ResponseWriter, r *http.Request, _ map[string]string) {
			healthz(w, r)
		},
	)
}

// httpProtocols is what the HTTP port speaks: HTTP/1.1, HTTP/2 over TLS (by
// ALPN) and HTTP/2 in cleartext (h2c, prior knowledge), so a client gets
// multiplexing and full-duplex streams with or without a certificate. gRPC
// keeps its own port; this is the REST and Connect surface.
func httpProtocols() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetHTTP2(true)
	p.SetUnencryptedHTTP2(true)
	return p
}
