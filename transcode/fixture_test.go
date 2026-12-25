package transcode_test

// fixture_test.go is a small hand-built gateway: a table with status tables and
// a dispatcher whose behavior a test sets per call.

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/codec"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// Handler indexes of the fixture.
const (
	hPlain = iota
	hOver
	hWatch
	hEmpty
)

// defaultHTTP and defaultClose are the defaults of protocol 5.2 and 6.4.8.
var defaultHTTP = [route.Codes]uint16{200, 499, 500, 400, 504, 404, 409, 403, 429, 400, 409, 400, 501, 500, 503, 500, 401}

func defaultClose() [route.Codes]uint16 {
	var out [route.Codes]uint16
	for i := range out {
		out[i] = uint16(4000 + i)
	}
	out[0] = 1000
	return out
}

// statusTables and closeTables are two tables each: 0 moves FAILED_PRECONDITION to 412 and
// INVALID_ARGUMENT to 422 and UNAVAILABLE's close code to 4503; 1 also moves
// ALREADY_EXISTS to 422 and its close code to 4409.
func statusTables() []route.CodeTable {
	global := route.CodeTable(defaultHTTP)
	global[9], global[3] = 412, 422
	method := global
	method[6] = 422
	return []route.CodeTable{global, method}
}

func closeTables() []route.CodeTable {
	global := route.CodeTable(defaultClose())
	global[14] = 4503
	method := global
	method[6] = 4409
	return []route.CodeTable{global, method}
}

// fixtureTable builds the route table; withTables false leaves it with none.
func fixtureTable(withTables, headers bool) *route.Table {
	get := func(name string, handler int) route.Route {
		return route.Route{
			Method: "GET", Segments: []route.Match{route.Literal("v1"), route.Literal(name)},
			Template: "/v1/" + name, Handler: handler,
		}
	}
	table := route.NewTable([]route.Route{
		get("plain", hPlain), get("over", hOver), get("watch", hWatch), get("empty", hEmpty),
	}, []route.Method{
		{Name: "Plain", FullName: "t.v1.S.Plain"},
		{Name: "Over", FullName: "t.v1.S.Over", Success: 202, Status: 1},
		{Name: "Watch", FullName: "t.v1.S.Watch", ServerStream: true},
		{Name: "Empty", FullName: "t.v1.S.Empty", Success: 204},
	})
	if withTables {
		table.WithStatus(statusTables(), headers).WithCloseCodes(closeTables())
	} else {
		table.WithStatus(nil, headers)
	}
	return table
}

// dispatcher is a Dispatcher and StreamDispatcher driven by two functions.
type dispatcher struct {
	unary  func(*transcode.Call) (*transcode.Reply, error)
	stream func(*transcode.Call, *transcode.Stream) error
}

func (d dispatcher) Dispatch(c *transcode.Call) (*transcode.Reply, error) { return d.unary(c) }

func (d dispatcher) DispatchStream(c *transcode.Call, s *transcode.Stream) error {
	return d.stream(c, s)
}

// failWith returns a dispatcher whose calls fail with err.
func failWith(err error) dispatcher {
	return dispatcher{
		unary:  func(*transcode.Call) (*transcode.Reply, error) { return nil, err },
		stream: func(*transcode.Call, *transcode.Stream) error { return err },
	}
}

// respondWith returns a dispatcher whose unary calls reply with reply.
func respondWith(reply *transcode.Reply) dispatcher {
	return dispatcher{
		unary:  func(*transcode.Call) (*transcode.Reply, error) { return reply, nil },
		stream: func(*transcode.Call, *transcode.Stream) error { return nil },
	}
}

// newHandler builds a handler over the fixture table.
func newHandler(table *route.Table, d dispatcher) *transcode.Handler {
	registry := codec.NewRegistry([]codec.Entry{{
		Name: "json", MediaTypes: []string{"application/json"}, Framing: codec.JSONArray,
	}})
	return transcode.New(table, registry, d, "test.example.com")
}

// answer is a recorded response. The recorder's body needs no closing.
type answer struct {
	StatusCode int
	Header     http.Header
	Body       io.Reader
}

// get serves a GET and returns the recorded response.
func get(t *testing.T, h *transcode.Handler, target string) answer {
	t.Helper()
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))
	return answer{StatusCode: recorder.Code, Header: recorder.Header(), Body: recorder.Body}
}

// code builds a failure with a code and a message.
func code(c apierr.Code) *apierr.Error { return apierr.New(c, "failed") }
