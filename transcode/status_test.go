package transcode_test

// status_test.go covers the status of a failed call (protocol 5.2): the defaults,
// the overrides, their precedence and what they do not apply to.

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// envelopeCode reads the envelope's "code" from a response.
func envelopeCode(t *testing.T, response answer) int {
	t.Helper()
	raw, _ := io.ReadAll(response.Body)
	var body struct {
		Error struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("not an envelope: %s", raw)
	}
	return body.Error.Code
}

func TestDefaultsOfAll17Codes(t *testing.T) {
	// A table with no status tables means the defaults, for every code.
	h := newHandler(fixtureTable(false, true), failWith(nil))
	method, _ := h.Table().Method(hPlain)
	closes := defaultClose()

	for i := 0; i < 17; i++ {
		var err error
		if i > 0 {
			err = code(apierr.Code(i))
		}
		got := h.Status(method, err)
		if got.Code != apierr.Code(i) || got.HTTP != int(defaultHTTP[i]) || got.Close != int(closes[i]) {
			t.Errorf("code %d: got %+v, want http %d close %d", i, got, defaultHTTP[i], closes[i])
		}
		if (i == 0) != (got.Error == nil) {
			t.Errorf("code %d: error object %v", i, got.Error)
		}
		if got.Error != nil && got.Error.HTTP != got.HTTP {
			t.Errorf("code %d: envelope status %d, want %d", i, got.Error.HTTP, got.HTTP)
		}
	}
}

func TestOverridesGlobalAndPerMethod(t *testing.T) {
	tests := []struct {
		name     string
		target   string
		code     apierr.Code
		want     int
		wantBody int
	}{
		{"global", "/v1/plain", apierr.FailedPrecondition, 412, 412},
		{"global on the other method", "/v1/over", apierr.FailedPrecondition, 412, 412},
		{"per method", "/v1/over", apierr.AlreadyExists, 422, 422},
		{"per method does not leak", "/v1/plain", apierr.AlreadyExists, 409, 409},
		{"unlisted keeps the default", "/v1/over", apierr.NotFound, 404, 404},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newHandler(fixtureTable(true, true), failWith(code(test.code)))
			response := get(t, h, test.target)
			if response.StatusCode != test.want {
				t.Errorf("status = %d, want %d", response.StatusCode, test.want)
			}
			if got := envelopeCode(t, response); got != test.wantBody {
				t.Errorf("envelope code = %d, want %d", got, test.wantBody)
			}
		})
	}
}

func TestStatusSetInCodeBeatsOverrides(t *testing.T) {
	tests := []struct {
		name string
		err  *apierr.Error
		want int
	}{
		{"named status wins", code(apierr.AlreadyExists).WithHTTP(409), 409},
		{"named equal to the default still wins", code(apierr.FailedPrecondition).WithHTTP(400), 400},
		{"a 412 on one error", code(apierr.FailedPrecondition).WithHTTP(412), 412},
		{"200 is ignored", code(apierr.FailedPrecondition).WithHTTP(200), 412},
		{"399 is ignored", code(apierr.AlreadyExists).WithHTTP(399), 422},
		{"600 is ignored", code(apierr.NotFound).WithHTTP(600), 404},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newHandler(fixtureTable(true, true), failWith(test.err))
			response := get(t, h, "/v1/over")
			if response.StatusCode != test.want {
				t.Errorf("status = %d, want %d", response.StatusCode, test.want)
			}
			if got := envelopeCode(t, response); got != test.want {
				t.Errorf("envelope code = %d, want %d", got, test.want)
			}
		})
	}
}

func TestRoutingAndNamedGatewayFailuresAreNotOverridden(t *testing.T) {
	h := newHandler(fixtureTable(true, true), failWith(code(apierr.Internal)))

	tests := []struct {
		name    string
		method  string
		target  string
		headers map[string]string
		want    int
	}{
		{"route not found", "GET", "/nowhere", nil, 404},
		{"method not allowed", "DELETE", "/v1/plain", nil, 405},
		{"unsupported media type", "GET", "/v1/plain", map[string]string{"Content-Type": "text/plain"}, 415},
		{"not acceptable", "GET", "/v1/plain", map[string]string{"Accept": "text/plain"}, 406},
		{"binding failure follows the table", "GET", "/v1/plain?$bad=1", nil, 422},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), test.method, test.target, strings.NewReader(""))
			for name, value := range test.headers {
				request.Header.Set(name, value)
			}
			recorder := httptest.NewRecorder()
			h.ServeHTTP(recorder, request)
			if recorder.Code != test.want {
				t.Errorf("status = %d, want %d", recorder.Code, test.want)
			}
		})
	}
}

func TestNotFoundRouteStaysDefaultUnderAGlobalOverride(t *testing.T) {
	table := fixtureTable(true, true)
	all := table.Statuses()
	all[0][5] = 410 // NOT_FOUND moved for every method
	h := newHandler(table, failWith(code(apierr.NotFound)))

	if got := get(t, h, "/nowhere").StatusCode; got != 404 {
		t.Errorf("routing failure = %d, want 404", got)
	}
	if got := get(t, h, "/v1/plain").StatusCode; got != 410 {
		t.Errorf("service failure = %d, want 410", got)
	}
}

func TestStatusFunctionUsesTheMethodsTable(t *testing.T) {
	h := newHandler(fixtureTable(true, true), failWith(nil))
	over, _ := h.Table().Method(hOver)
	plain, _ := h.Table().Method(hPlain)

	got := h.Status(over, code(apierr.AlreadyExists))
	if got.HTTP != 422 || got.Close != 4409 || got.Code != apierr.AlreadyExists {
		t.Errorf("over: %+v", got)
	}
	if got := h.Status(plain, code(apierr.Unavailable)); got.HTTP != 503 || got.Close != 4503 {
		t.Errorf("plain: %+v", got)
	}
	if got := h.Status(over, nil); got.HTTP != 202 || got.Close != 1000 || got.Error != nil {
		t.Errorf("success: %+v", got)
	}
}
