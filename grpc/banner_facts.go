package grpc

import (
	"fmt"
	"net/url"
	"os"

	"github.com/the-protobuf-project/runtime-go/agents"
	"github.com/the-protobuf-project/runtime-go/agents/a2a"
	"github.com/the-protobuf-project/runtime-go/grpc/options"
	"github.com/the-protobuf-project/runtime-go/grpc/shared"
)

// bannerRow is one line of the startup summary.
type bannerRow struct {
	Section, Component, Address, Detail string
}

// bannerFacts is everything the startup banner says. The default renderer
// (banner.go) and the plain one built with the runtime_plainbanner tag
// (banner_plain.go) draw these facts and nothing else, so the two cannot
// disagree about what the server is listening on.
type bannerFacts struct {
	Name        string
	Version     string
	Environment options.ServerEnvironment
	Build       string
	Rows        []bannerRow
}

// printStartupBanner prints the service name, a build info line and the
// startup summary. Warnings follow the summary so they always appear below it.
func (s *HybridServer) printStartupBanner(endpoints []agents.Endpoint) {
	renderBanner(os.Stdout, s.bannerFacts(endpoints))
	s.logBannerWarnings()
}

// reflectionEnabled reports whether the environment serves gRPC reflection.
func (s *HybridServer) reflectionEnabled() bool {
	return s.opts.Environment == options.Debug || s.opts.Environment == options.Development
}

// bannerFacts gathers what the banner shows, in the order it shows it.
func (s *HybridServer) bannerFacts(endpoints []agents.Endpoint) bannerFacts {
	f := bannerFacts{
		Name:        s.opts.ServiceName,
		Version:     s.opts.Version,
		Environment: s.opts.Environment,
		Build:       buildHash(),
	}
	add := func(section, component, addr, detail string) {
		f.Rows = append(f.Rows, bannerRow{section, component, addr, detail})
	}

	grpcAddr := fmt.Sprintf("%s:%d", s.opts.GRPC.Host, s.opts.GRPC.Port)
	if s.grpcServer != nil {
		for _, name := range grpcServiceNamesFromMap(s.grpcServer.GetServiceInfo()) {
			add("gRPC", name, grpcAddr, tlsLabel(s.cert != nil))
		}
	}
	if s.opts.EnableHealth {
		add("gRPC", "Health Check", grpcAddr, "grpc.health.v1")
	}
	if s.reflectionEnabled() {
		add("gRPC", "Reflection", grpcAddr, "grpcurl-compatible")
	}
	add("gRPC", "OpenTelemetry", grpcAddr, "spans + metrics via the application's telemetry")

	// Agent protocols, MCP and A2A, in the order the runtime brought them up.
	counts := map[agents.Protocol]int{}
	for _, ep := range endpoints {
		counts[ep.Protocol]++
		section, label := "MCP", "Server"
		host, port := s.opts.MCP.Host, s.opts.MCP.Port
		if ep.Protocol == agents.A2A {
			section, label = "A2A", "Agent"
			host, port = s.opts.A2A.Host, s.opts.A2A.Port
		}
		add(section,
			fmt.Sprintf("%s %d  (%s)", label, counts[ep.Protocol], ep.Transport),
			fmt.Sprintf("%s:%d", host, port),
			endpointDetail(ep),
		)
	}

	if s.opts.EnableHTTP {
		scheme := "http"
		if s.cert != nil {
			scheme = "https"
		}
		add("HTTP/1.1", pluralise(len(s.httpServiceFuncs), "REST Route")+"  +  /health",
			fmt.Sprintf("%s:%d", s.opts.HTTP.Host, s.opts.HTTP.Port), scheme)
	}
	if s.opts.ExperimentalHttp3 {
		add("HTTP/3 ⚗", "REST Gateway (QUIC)",
			fmt.Sprintf("%s:%d", s.opts.HTTP.Host, s.opts.HTTP.Port+1), "TLS 1.3")
	}
	return f
}

// endpointDetail is the Detail cell of an agent endpoint's row.
func endpointDetail(ep agents.Endpoint) string {
	detail := ep.URL
	if u, err := url.Parse(ep.URL); err == nil && u.Path != "" {
		detail = u.Path
	}
	if ep.Protocol == agents.A2A && ep.Detail != "" {
		// The card is what a client fetches first, so the summary says where
		// it is rather than making someone guess the well-known path.
		detail += "  card " + a2a.AgentCardPath
	}
	if ep.Protocol == agents.MCP && ep.Detail != "" {
		detail = ep.Detail
	}
	return detail
}

// logBannerWarnings logs what the operator should notice once the banner is up.
func (s *HybridServer) logBannerWarnings() {
	if s.cert == nil {
		shared.Telemetry().Logger.Warn("gRPC: running without TLS (plaintext)")
	}
	if s.opts.EnableHealth {
		shared.Telemetry().Logger.Debug("Health check service enabled")
	}
	if s.reflectionEnabled() {
		shared.Telemetry().Logger.Debug("Reflection service enabled (dev/debug only)")
	}
}
