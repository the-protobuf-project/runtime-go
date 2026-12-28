// Package linktelemetry turns the call tracing of a Link into operations of
// runtime-go's telemetry contracts: a call is a client span at the caller and a
// server span at the callee, a publish a producer and a consumer span, each
// with the moments of tracing-events.md as span events and as attributes with
// their real times. It is a module of its own (link/telemetry), so the link
// module has no dependency on telemetry or on any SDK behind it.
//
//	a := linktelemetry.New(client.Signals(), "udp", names) // client is runtime-go/observability's
//	defer a.Close()
//	l, _ := udp.Connect(ctx, addr, link.NewConfig(link.WithTrace(a, trace.DefaultMask)))
//
// The adapter never blocks the link: Trace makes one non-blocking send into a
// bounded channel and counts an event it had to drop; one worker goroutine
// does the span work. Level 1 ties the client span and the server span of one
// call by the attribute link.call.key, the same string at both ends; it does
// not make one the parent of the other, which needs the context on the wire.
package linktelemetry
