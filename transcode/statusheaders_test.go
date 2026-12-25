package transcode_test

// statusheaders_test.go covers the success status, the 204 without a body and
// the gRPC status headers and trailer (protocol 5.2).

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

func TestSuccessStatus(t *testing.T) {
	tests := []struct {
		name   string
		target string
		reply  *transcode.Reply
		want   int
	}{
		{"default", "/v1/plain", transcode.NewReply(0, []byte("{}")), 200},
		{"method override", "/v1/over", transcode.NewReply(0, []byte("{}")), 202},
		{"explicit beats the override", "/v1/over", transcode.NewReply(201, []byte("{}")), 201},
		{"explicit 200 beats the override", "/v1/over", transcode.NewReply(200, []byte("{}")), 200},
		{"existing callers keep their status", "/v1/plain", transcode.NewReply(200, []byte("{}")), 200},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newHandler(fixtureTable(true, true), respondWith(test.reply))
			if got := get(t, h, test.target).StatusCode; got != test.want {
				t.Errorf("status = %d, want %d", got, test.want)
			}
		})
	}
}

func TestNoContentWritesNoBody(t *testing.T) {
	// The reply carries a body, and the method's success override is 204.
	h := newHandler(fixtureTable(true, true), respondWith(transcode.NewReply(0, []byte("{}"))))
	response := get(t, h, "/v1/empty")
	body, _ := io.ReadAll(response.Body)

	if response.StatusCode != 204 || len(body) != 0 {
		t.Errorf("status = %d, body = %q, want 204 and none", response.StatusCode, body)
	}
}

func TestStatusHeaders(t *testing.T) {
	ok := transcode.NewReply(0, []byte("{}"))
	tests := []struct {
		name     string
		d        dispatcher
		target   string
		wantCode string
		wantName string
	}{
		{"success", respondWith(ok), "/v1/plain", "0", "OK"},
		{"success with an override", respondWith(ok), "/v1/over", "0", "OK"},
		{"service failure", failWith(code(apierr.AlreadyExists)), "/v1/over", "6", "ALREADY_EXISTS"},
		{"gateway failure", respondWith(ok), "/v1/plain?$bad=1", "3", "INVALID_ARGUMENT"},
		{"routing failure", respondWith(ok), "/nowhere", "5", "NOT_FOUND"},
		{"stream failing before its first message", failWith(code(apierr.PermissionDenied)), "/v1/watch", "7", "PERMISSION_DENIED"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := get(t, newHandler(fixtureTable(true, true), test.d), test.target)
			if got := response.Header.Get("Grpc-Status"); got != test.wantCode {
				t.Errorf("Grpc-Status = %q, want %q", got, test.wantCode)
			}
			if got := response.Header.Get("Grpc-Status-Name"); got != test.wantName {
				t.Errorf("Grpc-Status-Name = %q, want %q", got, test.wantName)
			}
		})
	}
}

func TestStatusHeadersOff(t *testing.T) {
	for _, target := range []string{"/v1/plain", "/nowhere", "/v1/plain?$bad=1"} {
		h := newHandler(fixtureTable(true, false), respondWith(transcode.NewReply(0, nil)))
		response := get(t, h, target)
		if response.Header.Get("Grpc-Status") != "" || response.Header.Get("Grpc-Status-Name") != "" {
			t.Errorf("%s: status headers present with headers off: %v", target, response.Header)
		}
	}
}

func TestCleanStreamEndsWithGrpcStatusZero(t *testing.T) {
	d := dispatcher{
		unary: func(*transcode.Call) (*transcode.Reply, error) { return nil, errors.New("not a unary call") },
		stream: func(_ *transcode.Call, s *transcode.Stream) error {
			return s.Send([]byte("{}"))
		},
	}
	// Headers off: the trailer is required regardless (protocol 5.2).
	h := newHandler(fixtureTable(true, false), d)
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/watch", nil))
	response := recorder.Result()
	io.Copy(io.Discard, response.Body)

	if got := response.Trailer.Get("grpc-status"); got != "0" {
		t.Errorf("grpc-status trailer = %q, want 0 (trailers %v)", got, response.Trailer)
	}
	if response.Header.Get("Grpc-Status") != "" {
		t.Error("a committed stream carries no Grpc-Status header")
	}
}

func TestCommittedStreamFailureReportsTheStatusItWouldHaveHad(t *testing.T) {
	d := dispatcher{
		unary: func(*transcode.Call) (*transcode.Reply, error) { return nil, errors.New("not a unary call") },
		stream: func(_ *transcode.Call, s *transcode.Stream) error {
			if err := s.Send([]byte("{}")); err != nil {
				return err
			}
			return code(apierr.FailedPrecondition)
		},
	}
	h := newHandler(fixtureTable(true, true), d)
	recorder := httptest.NewRecorder()
	func() {
		defer func() {
			r := recover()
			if err, ok := r.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
				t.Fatalf("recovered %v, want ErrAbortHandler", r)
			}
		}()
		h.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/watch", nil))
	}()

	if recorder.Code != 200 {
		t.Errorf("status line = %d, want the spent 200", recorder.Code)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"code":412`) {
		t.Errorf("in-band envelope does not carry 412: %s", body)
	}
	if got := recorder.Result().Trailer.Get("grpc-status"); got != "9" {
		t.Errorf("grpc-status trailer = %q, want 9", got)
	}
}
