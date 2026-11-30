package grpc

import (
	"github.com/the-protobuf-project/runtime-go/grpc/shared"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// SetServingStatus sets what grpc.health.v1 reports for service, "" being the
// server as a whole. The server starts as SERVING and every other service as
// unknown until it is set here. A status may be set before Start, and it
// holds across Restart. Watchers of service are told of the change.
//
// It has no effect unless [options.Options.EnableHealth] is set, since there
// is then no health service to report it.
func (s *HybridServer) SetServingStatus(service string, status grpc_health_v1.HealthCheckResponse_ServingStatus) {
	shared.Telemetry().Logger.Debugf("gRPC: health status of %q set to %s", service, status)
	s.health.SetServingStatus(service, status)
}

// registerHealth registers the standard gRPC health checking service when
// [options.Options.EnableHealth] is set.
func (s *HybridServer) registerHealth() {
	if !s.opts.EnableHealth {
		shared.Telemetry().Logger.Debugf("gRPC: health check disabled (EnableHealth=false)")
		return
	}
	shared.Telemetry().Logger.Debugf("gRPC: registering health check service (grpc.health.v1)")
	grpc_health_v1.RegisterHealthServer(s.grpcServer, s.health)
}
