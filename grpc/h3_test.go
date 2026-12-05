package grpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/the-protobuf-project/runtime-go/grpc/options"
)

// h3Opts is mcpOpts with HTTP and HTTP/3 on and MCP off. HTTP/3 listens on
// UDP at the HTTP port + 1, which freePorts does not reserve, so the HTTP port
// is picked again until that UDP port is free as well.
func h3Opts(t *testing.T) options.Options {
	t.Helper()
	for range 50 {
		opts := mcpOpts(t)
		opts.EnableMCP, opts.EnableHTTP, opts.ExperimentalHttp3 = false, true, true
		var lc net.ListenConfig
		udp, err := lc.ListenPacket(context.Background(), "udp", fmt.Sprintf(":%d", opts.HTTP.Port+1))
		if err != nil {
			continue
		}
		if err := udp.Close(); err != nil {
			t.Fatal(err)
		}
		return opts
	}
	t.Fatal("no HTTP port whose next UDP port is free")
	return options.Options{}
}

// answer is what a GET returned, its body already closed.
type answer struct {
	status, proto string
	major         int
	altSvc        string
}

// fetch is GET url with client, failing the test if the request fails.
func fetch(t *testing.T, client *http.Client, url string) answer {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	return answer{status: resp.Status, proto: resp.Proto, major: resp.ProtoMajor, altSvc: resp.Header.Get("Alt-Svc")}
}

// h3Client speaks HTTP/3 only, trusting roots.
func h3Client(t *testing.T, roots *x509.CertPool) *http.Client {
	t.Helper()
	transport := &http3.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	t.Cleanup(func() { _ = transport.Close() })
	return &http.Client{Transport: transport, Timeout: 5 * time.Second}
}

// WithHTTP3Certificate serves HTTP/3 with TLS and leaves the HTTP port
// plaintext, without advertising HTTP/3 there.
func TestHTTP3Certificate_KeepsTCPPlaintext(t *testing.T) {
	certFile, keyFile, roots := selfSigned(t)
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	opts := h3Opts(t)
	startHybrid(t, NewHybridServer(opts, WithHTTP3Certificate(cert)))

	plain := fetch(t, &http.Client{Timeout: 5 * time.Second}, fmt.Sprintf("http://127.0.0.1:%d/health", opts.HTTP.Port))
	if plain.status != "200 OK" || plain.altSvc != "" {
		t.Errorf("plaintext /health: %s, Alt-Svc %q; want 200 and none", plain.status, plain.altSvc)
	}

	h3 := fetch(t, h3Client(t, roots), fmt.Sprintf("https://127.0.0.1:%d/health", opts.HTTP.Port+1))
	if h3.status != "200 OK" || h3.major != 3 {
		t.Errorf("HTTP/3 /health: %s over %s", h3.status, h3.proto)
	}
}

// With the HTTP port on TLS too, its responses name the HTTP/3 port.
func TestHTTP3_AltSvcOnTLSPort(t *testing.T) {
	certFile, keyFile, roots := selfSigned(t)
	opts := h3Opts(t)
	startHybrid(t, NewHybridServer(opts, WithCertificates(certFile, keyFile)))

	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots},
	}}
	tcp := fetch(t, client, fmt.Sprintf("https://127.0.0.1:%d/health", opts.HTTP.Port))
	want := fmt.Sprintf(`h3=":%d"; ma=86400`, opts.HTTP.Port+1)
	if got := tcp.altSvc; got != want {
		t.Errorf("Alt-Svc %q; want %q", got, want)
	}
}

// HTTP/3 without any certificate does not start.
func TestHTTP3_NeedsACertificate(t *testing.T) {
	opts := h3Opts(t)
	if err := NewHybridServer(opts).Start(); err == nil {
		t.Fatal("Start with HTTP/3 and no certificate succeeded")
	}
}
