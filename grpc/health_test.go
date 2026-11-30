package grpc

import (
	"fmt"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// healthServer starts a HybridServer with grpc.health.v1 on, after set has
// run against it, and returns a health client dialed over its gRPC port.
func healthServer(t *testing.T, set func(*HybridServer)) (*HybridServer, grpc_health_v1.HealthClient) {
	t.Helper()
	opts := mcpOpts(t)
	opts.EnableMCP = false
	opts.EnableHealth = true
	s := NewHybridServer(opts)
	if set != nil {
		set(s)
	}
	startHybrid(t, s)
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", opts.GRPC.Port),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return s, grpc_health_v1.NewHealthClient(conn)
}

// wantHealth fails unless a Check of service answers want.
func wantHealth(t *testing.T, c grpc_health_v1.HealthClient, service string, want grpc_health_v1.HealthCheckResponse_ServingStatus) {
	t.Helper()
	resp, err := c.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: service})
	if err != nil {
		t.Fatalf("Check(%q): %v", service, err)
	}
	if resp.GetStatus() != want {
		t.Fatalf("Check(%q) = %v, want %v", service, resp.GetStatus(), want)
	}
}

// A status set before Start is what the health service first reports, beside
// the server-wide SERVING.
func TestHybridServer_SetServingStatusBeforeStart(t *testing.T) {
	_, c := healthServer(t, func(s *HybridServer) {
		s.SetServingStatus("test.Robots", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	})
	wantHealth(t, c, "", grpc_health_v1.HealthCheckResponse_SERVING)
	wantHealth(t, c, "test.Robots", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
}

// A status set while serving changes what the next Check reports, for one
// service or for the whole server, and survives a Restart.
func TestHybridServer_SetServingStatusWhileServing(t *testing.T) {
	s, c := healthServer(t, nil)
	s.SetServingStatus("test.Robots", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	wantHealth(t, c, "test.Robots", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	s.SetServingStatus("test.Robots", grpc_health_v1.HealthCheckResponse_SERVING)
	wantHealth(t, c, "test.Robots", grpc_health_v1.HealthCheckResponse_SERVING)

	s.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	if err := s.Restart(); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	wantHealth(t, c, "", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	wantHealth(t, c, "test.Robots", grpc_health_v1.HealthCheckResponse_SERVING)
}

// With the health service off there is nothing to report to, and setting a
// status is harmless.
func TestHybridServer_SetServingStatusWithoutHealth(t *testing.T) {
	s := NewHybridServer(baseOpts())
	s.SetServingStatus("test.Robots", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
}
