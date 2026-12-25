package transcode

// channels_frame_test.go pins how the top level of a client frame and the value
// of an open are read (protocol 6.5.2).

import (
	"strings"
	"testing"
)

func TestParseChannelFrame(t *testing.T) {
	for _, c := range []struct {
		in    string
		ok    bool
		n     uint32
		key   chanKey
		value string
	}{
		{`{"channel":1,"open":{"path":"/x"}}`, true, 1, keyOpen, `{"path":"/x"}`},
		{`{"message":{"a":"}{","b":[1,2,{"c":"\""}]},"channel":2147483647}`, true, 2147483647, keyMessage, `{"a":"}{","b":[1,2,{"c":"\""}]}`},
		{" \n{ \"channel\" : 7 , \"end\" : null }\t", true, 7, keyEnd, "null"},
		{`{"channel":3,"cancel":0}`, true, 3, keyCancel, "0"},
		{`{"channel":3,"credit":8}`, true, 3, keyCredit, "8"},
		{`{"chann\u0065l":4,"mess\u0061ge":"s"}`, true, 4, keyMessage, `"s"`},
		{`{"channel":5,"message":"a\"}"}`, true, 5, keyMessage, `"a\"}"`},
		{`{"channel":6,"message":-1.5e3}`, true, 6, keyMessage, "-1.5e3"},
		{`{"channel":6,"message":true}`, true, 6, keyMessage, "true"},

		{"", false, 0, 0, ""}, {`{}`, false, 0, 0, ""}, {`[]`, false, 0, 0, ""}, {`{"channel":1}`, false, 0, 0, ""},
		{`{"end":{}}`, false, 0, 0, ""}, {`{"channel":0,"end":1}`, false, 0, 0, ""},
		{`{"channel":2147483648,"end":1}`, false, 0, 0, ""}, {`{"channel":-3,"end":1}`, false, 0, 0, ""},
		{`{"channel":1.0,"end":1}`, false, 0, 0, ""}, {`{"channel":"1","end":1}`, false, 0, 0, ""},
		{`{"channel":01,"end":1}`, false, 0, 0, ""}, {`{"channel":1,"channel":1,"end":1}`, false, 0, 0, ""},
		{`{"channel":1,"end":1,"end":1}`, false, 0, 0, ""}, {`{"channel":1,"end":1,"cancel":1}`, false, 0, 0, ""},
		{`{"channel":1,"status":{}}`, false, 0, 0, ""}, {`{"channel":1,"other":1}`, false, 0, 0, ""},
		{`{"channel":1,"end":1`, false, 0, 0, ""}, {`{"channel":1,"end":1}}`, false, 0, 0, ""},
		{`{"channel":1,"message":{"a":}}`, false, 0, 0, ""},
	} {
		f, ok := parseChannelFrame([]byte(c.in))
		if ok != c.ok || (ok && (f.n != c.n || f.key != c.key || string(f.value) != c.value)) {
			t.Errorf("%q: %v %+v, want %v %d %d %q", c.in, ok, f, c.ok, c.n, c.key, c.value)
		}
	}
}

func TestSmallInt(t *testing.T) {
	for in, want := range map[string]int64{"0": 0, "7": 7, "2147483647": 2147483647, "10": 10} {
		if n, ok := smallInt([]byte(in)); !ok || n != want {
			t.Errorf("%s: %d %v", in, n, ok)
		}
	}
	for _, in := range []string{"", "-1", "01", "2147483648", "99999999999", "1.0", "1e1", "+1", " 1", "a"} {
		if _, ok := smallInt([]byte(in)); ok {
			t.Errorf("%q was accepted", in)
		}
	}
}

func TestParseOpen(t *testing.T) {
	o, err := parseOpen([]byte(`{"path":"/v1/x?a=1","credit":0,"metadata":{"Grpc-Timeout":"30S","x-a":"b c"}}`))
	if err != nil || o.path != "/v1/x?a=1" || o.credit != 0 || len(o.metadata) != 2 || o.metadata[0] != [2]string{"Grpc-Timeout", "30S"} {
		t.Fatalf("%+v %v", o, err)
	}
	if o, err = parseOpen([]byte(`{"path":"/"}`)); err != nil || o.credit != 16 {
		t.Fatalf("the default credit: %+v %v", o, err)
	}
	if o, err = parseOpen([]byte(`{"credit":2147483647,"path":"/","metadata":{}}`)); err != nil || o.credit != 2147483647 {
		t.Fatalf("%+v %v", o, err)
	}
	for _, in := range []string{``, `{`, `{}`, `{"path":""}`, `{"path":"x"}`, `{"path":"/","credit":-1}`, `{"path":"/","credit":1.5}`,
		`{"path":"/","credit":"1"}`, `{"path":"/","credit":2147483648}`, `{"path":"/","x":1}`, `{"path":"/","path":"/"}`,
		`{"path":"/","credit":1,"credit":1}`, `{"path":"/","metadata":null}`, `{"path":"/","metadata":{"a":null}}`,
		`{"path":"/","metadata":{"a b":"c"}}`, `{"path":"/","metadata":{"":"c"}}`, `{"path":"/","metadata":{"a":"\u0001"}}`,
		`{"path":"/","metadata":{"a":"1","A":"2"}}`, `{"path":"/"} {}`, `{"path":"/"}x`, `[]`} {
		if _, err := parseOpen([]byte(in)); err == nil {
			t.Errorf("%q was accepted", in)
		}
	}
}

func TestForbiddenMetadata(t *testing.T) {
	for _, name := range []string{"Host", "ORIGIN", "cookie", "Forwarded", "X-Forwarded-For", "x-forwarded-", "X-Real-Ip",
		"Sec-Websocket-Key", "sec-ch-ua", "Connection", "Upgrade", "Keep-Alive", "TE", "Trailer", "Transfer-Encoding",
		"Proxy-Authenticate", "Proxy-Authorization"} {
		if got := forbiddenMetadata([][2]string{{"x-ok", "1"}, {name, "v"}}); !strings.EqualFold(got, name) {
			t.Errorf("%s: %q", name, got)
		}
	}
	for _, name := range []string{"Authorization", "grpc-timeout", "x-request-id", "X-Forward", "secret", "cookies", "hosts"} {
		if got := forbiddenMetadata([][2]string{{name, "v"}}); got != "" {
			t.Errorf("%s was refused", name)
		}
	}
}

func TestAppendChannelHead(t *testing.T) {
	if got := string(appendChannelHead(nil, 2147483647)); got != `{"channel":2147483647,` {
		t.Fatal(got)
	}
}

func BenchmarkParseChannelFrame(b *testing.B) {
	frame := []byte(`{"channel":12,"message":{"text":"hello, world","n":[1,2,3],"nested":{"a":true}}}`)
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := parseChannelFrame(frame); !ok {
			b.Fatal("not a frame")
		}
	}
}
