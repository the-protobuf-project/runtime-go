package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/quic-go/quic-go/http3"
	"github.com/the-protobuf-project/runtime-go/grpc/shared"
)

// http3Certificate is the certificate the HTTP/3 listener serves: its own
// ([WithHTTP3Certificate]) when given, else the server's ([WithCertificates]),
// else nil.
func (s *HybridServer) http3Certificate() *tls.Certificate {
	if s.http3Cert != nil {
		return s.http3Cert
	}
	return s.cert
}

// startHTTP3ExperimentalServer initializes and runs an experimental HTTP/3 server,
// serving the same grpc-gateway endpoints over the QUIC protocol.
//
// This server listens on all network interfaces on the configured HTTP port + 1.
// A valid TLS certificate must be provided ([WithHTTP3Certificate] or
// [WithCertificates]), as HTTP/3 requires TLS 1.3.
// The UDP socket is bound before this returns, so a client can reach the
// server as soon as Start does and a taken port fails Start; serving runs in
// a separate goroutine.
func (s *HybridServer) startHTTP3ExperimentalServer() error {
	addr := fmt.Sprintf(":%d", s.opts.HTTP.Port+1)
	shared.Telemetry().Logger.Debugf("HTTP/3: initializing experimental QUIC server on %s", addr)

	tlsConf := &tls.Config{MinVersion: tls.VersionTLS13}
	if cert := s.http3Certificate(); cert != nil {
		shared.Telemetry().Logger.Debugf("HTTP/3: loading TLS certificate into QUIC config")
		tlsConf.Certificates = []tls.Certificate{*cert}
	} else {
		shared.Telemetry().Logger.Warn("HTTP/3: no certificate configured; server will fail to start")
	}

	shared.Telemetry().Logger.Debugf("HTTP/3: configuring ALPN tokens for QUIC")
	http3.ConfigureTLSConfig(tlsConf)

	s.http3Server = &http3.Server{
		Addr:      addr,
		Handler:   s.serveHandler(),
		TLSConfig: tlsConf,
	}
	shared.Telemetry().Logger.Debugf("HTTP/3: server instance created, reusing grpc-gateway mux")

	shared.Telemetry().Logger.Debugf("HTTP/3: ensuring dashboard gateway on shared mux")

	var lc net.ListenConfig
	conn, err := lc.ListenPacket(context.Background(), "udp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on HTTP/3 address: %w", err)
	}
	s.http3Conn = conn

	shared.Telemetry().Logger.Warnf("Starting experimental HTTP/3 server on %s", addr)
	go func(srv *http3.Server) {
		if err := srv.Serve(conn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			_ = shared.Telemetry().Logger.Errorf("HTTP/3 server failed: %v", err)
		}
	}(s.http3Server)
	return nil
}

// withAltSvc advertises the HTTP/3 listener on the HTTP port's responses
// (Alt-Svc, RFC 7838; RFC 9114 section 3.1.1), so a client that speaks HTTP/3
// moves to it. Only when the HTTP port is itself TLS: clients use an
// alternative only for an https origin, and it must hold a certificate valid
// for that origin, which a cleartext port cannot vouch for.
func (s *HybridServer) withAltSvc(h http.Handler) http.Handler {
	if !s.opts.ExperimentalHttp3 || s.cert == nil {
		return h
	}
	value := fmt.Sprintf(`h3=":%d"; ma=86400`, s.opts.HTTP.Port+1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Alt-Svc", value)
		h.ServeHTTP(w, r)
	})
}
