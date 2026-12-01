package grpc

import (
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/agents"
	"github.com/the-protobuf-project/runtime-go/grpc/options"
)

// bannerTestServer is a server whose banner has a row of every kind, HTTP/3
// included, so each renderer's test can check every fact reaches the output.
func bannerTestServer() *HybridServer {
	opts := baseOpts()
	opts.ServiceName = "fleet"
	opts.Version = "1.2.3"
	opts.EnableHealth = true
	opts.EnableHTTP = true
	opts.ExperimentalHttp3 = true
	opts.GRPC = options.GRPCOptions{Host: "0.0.0.0", Port: 50051}
	opts.HTTP = options.HTTPOptions{Host: "0.0.0.0", Port: 8080}
	opts.MCP.Host, opts.MCP.Port = "127.0.0.1", 8090
	opts.A2A.Host, opts.A2A.Port = "127.0.0.1", 8091
	return NewHybridServer(opts)
}

func bannerTestEndpoints() []agents.Endpoint {
	return []agents.Endpoint{
		{Protocol: agents.MCP, Transport: "streamable-http", URL: "http://127.0.0.1:8090/mcp"},
		{Protocol: agents.A2A, Transport: "jsonrpc", URL: "http://127.0.0.1:8091/a2a", Detail: "card"},
	}
}

func TestBannerFacts(t *testing.T) {
	BuildRevision = "abcdef0123"
	t.Cleanup(func() { BuildRevision = "" })

	f := bannerTestServer().bannerFacts(bannerTestEndpoints())
	if f.Name != "fleet" || f.Version != "1.2.3" || f.Environment != options.Development || f.Build != "abcdef0" {
		t.Fatalf("header facts = %+v", f)
	}
	want := []bannerRow{
		{"gRPC", "Health Check", "0.0.0.0:50051", "grpc.health.v1"},
		{"gRPC", "Reflection", "0.0.0.0:50051", "grpcurl-compatible"},
		{"gRPC", "OpenTelemetry", "0.0.0.0:50051", "spans + metrics via the application's telemetry"},
		{"MCP", "Server 1  (streamable-http)", "127.0.0.1:8090", "/mcp"},
		{"A2A", "Agent 1  (jsonrpc)", "127.0.0.1:8091", "/a2a  card /.well-known/agent-card.json"},
		{"HTTP/1.1", "0 REST Routes  +  /health", "0.0.0.0:8080", "http"},
		{"HTTP/3 ⚗", "REST Gateway (QUIC)", "0.0.0.0:8081", "TLS 1.3"},
	}
	if len(f.Rows) != len(want) {
		t.Fatalf("rows = %d, want %d: %+v", len(f.Rows), len(want), f.Rows)
	}
	for i, r := range want {
		if f.Rows[i] != r {
			t.Errorf("row %d = %+v, want %+v", i, f.Rows[i], r)
		}
	}
}

func TestBannerFacts_NoReflectionInProduction(t *testing.T) {
	opts := baseOpts()
	opts.Environment = options.Production
	f := NewHybridServer(opts).bannerFacts(nil)
	for _, r := range f.Rows {
		if r.Component == "Reflection" {
			t.Fatalf("production banner lists reflection: %+v", f.Rows)
		}
	}
}

// assertBannerFacts fails unless every fact of f appears in out.
func assertBannerFacts(t *testing.T, out string, f bannerFacts) {
	t.Helper()
	facts := make([]string, 0, 3+4*len(f.Rows))
	facts = append(facts, "Version: "+f.Version, "Environment: DEVELOPMENT", "Build: #"+f.Build)
	for _, r := range f.Rows {
		facts = append(facts, r.Section, r.Component, r.Address, r.Detail)
	}
	for _, s := range facts {
		if !strings.Contains(out, s) {
			t.Errorf("banner is missing %q:\n%s", s, out)
		}
	}
}
