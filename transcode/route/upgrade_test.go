package route_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// streamingTable has a streaming method bound to PATCH and a unary one bound
// to GET on a path the streaming one does not share.
func streamingTable() *route.Table {
	return route.NewTable([]route.Route{
		{Method: "PATCH", Segments: []route.Match{route.Literal("v1"), route.Literal("chat"), route.Single()},
			Captures: []route.Capture{{Field: []string{"room"}, JSON: "room", Start: 2, End: 3}},
			Template: "/v1/chat/{room}", Handler: 0},
		{Method: "GET", Segments: []route.Match{route.Literal("v1"), route.Literal("chat"), route.Literal("log")},
			Template: "/v1/chat/log", Handler: 1},
		{Method: "POST", Segments: []route.Match{route.Literal("v1"), route.Literal("jobs")},
			Verb: "run", Template: "/v1/jobs:run", Handler: 2},
	}, []route.Method{
		{Name: "Chat", ClientStream: true, ServerStream: true},
		{Name: "Log"},
		{Name: "Run", ClientStream: true},
	})
}

func TestResolveStreamingIgnoresTheHTTPMethod(t *testing.T) {
	resolved := streamingTable().ResolveStreaming("/v1/chat/r1")
	if resolved.Outcome != route.Matched || resolved.Route.Handler != 0 {
		t.Fatalf("%+v", resolved)
	}
	captures, err := resolved.Captures()
	if err != nil || captures["room"] != "r1" {
		t.Fatalf("%v %v", captures, err)
	}
}

func TestResolveStreamingSkipsUnaryMethods(t *testing.T) {
	// /v1/chat/log is a unary GET, but the streaming binding matches the same
	// path: an upgrade request reaches the stream.
	if resolved := streamingTable().ResolveStreaming("/v1/chat/log"); resolved.Route == nil || resolved.Route.Handler != 0 {
		t.Fatalf("%+v", resolved)
	}
	if resolved := streamingTable().ResolveStreaming("/v1/nowhere"); resolved.Outcome != route.NotFound {
		t.Fatalf("%+v", resolved)
	}
}

func TestResolveStreamingKnowsCustomVerbs(t *testing.T) {
	resolved := streamingTable().ResolveStreaming("/v1/jobs:run")
	if resolved.Outcome != route.Matched || resolved.Route.Handler != 2 || resolved.Verb != "run" {
		t.Fatalf("%+v", resolved)
	}
	if resolved := streamingTable().ResolveStreaming("/v1/jobs"); resolved.Outcome != route.NotFound {
		t.Fatalf("a verb binding matched without its verb: %+v", resolved)
	}
}
