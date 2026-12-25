package route

// upgrade.go resolves a WebSocket upgrade request (protocol 6.4.2).

// ResolveStreaming resolves a path against the bindings of streaming methods
// only, with the HTTP method ignored.
//
// An upgrade request is a GET whatever the binding says, so the HTTP method
// cannot tell bindings apart. The generator refuses two streaming bindings that
// overlap by path, which is what lets the first match win.
func (t *Table) ResolveStreaming(path string) Resolution {
	if t.hasVerbRoutes {
		segments, verb := SplitPath(path, true)
		if verb != "" {
			if resolved := t.scanStreaming(segments, verb); resolved.Outcome == Matched {
				return resolved
			}
		}
	}
	segments, _ := SplitPath(path, false)
	return t.scanStreaming(segments, "")
}

// scanStreaming finds the first streaming route that matches.
func (t *Table) scanStreaming(segments []string, verb string) Resolution {
	for i := range t.routes {
		route := &t.routes[i]
		method, ok := t.Method(route.Handler)
		if !ok || (!method.ServerStream && !method.ClientStream) || !route.Matches(segments, verb) {
			continue
		}
		return Resolution{Outcome: Matched, Route: route, Segments: segments, Verb: verb}
	}
	return Resolution{Outcome: NotFound, Segments: segments, Verb: verb}
}
