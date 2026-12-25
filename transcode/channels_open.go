package transcode

// channels_open.go reads the "open" of a channel (protocol 6.5.2, 6.5.3) and
// makes the request that the call is routed, bound and given to middleware as.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// defaultChannelCredit is the credit of open when it names none.
const defaultChannelCredit = 16

// maxCredit is the largest credit a side may hold (protocol 6.5.2).
const maxCredit = 1<<31 - 1

// openFrame is the value of "open".
type openFrame struct {
	path     string
	credit   int64
	metadata [][2]string
}

// errMalformedOpen is any way an open can be wrong in its keys, types or ranges.
var errMalformedOpen = errors.New("malformed open")

// parseOpen reads the value of "open": an object with a "path" that starts with
// "/", and optionally a "credit" from 0 to 2147483647 and "metadata", an object
// of strings that are valid header names and values. Another key, a repeated
// one, or any other type or range is an error.
func parseOpen(raw []byte) (openFrame, error) {
	o := openFrame{credit: defaultChannelCredit}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return o, errMalformedOpen
	}
	var havePath, haveCredit, haveMeta bool
	for dec.More() {
		t, err := dec.Token()
		key, _ := t.(string)
		if err != nil {
			return o, errMalformedOpen
		}
		switch {
		case key == "path" && !havePath:
			havePath = true
			t, err = dec.Token()
			path, ok := t.(string)
			if err != nil || !ok || !strings.HasPrefix(path, "/") {
				return o, errMalformedOpen
			}
			o.path = path
		case key == "credit" && !haveCredit:
			haveCredit = true
			t, err = dec.Token()
			number, ok := t.(json.Number)
			n, good := smallInt([]byte(number))
			if err != nil || !ok || !good {
				return o, errMalformedOpen
			}
			o.credit = n
		case key == "metadata" && !haveMeta:
			haveMeta = true
			if o.metadata, err = parseMetadata(dec); err != nil {
				return o, err
			}
		default:
			return o, errMalformedOpen
		}
	}
	if _, err := dec.Token(); err != nil || !havePath {
		return o, errMalformedOpen
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return o, errMalformedOpen
	}
	return o, nil
}

// parseMetadata reads an object of strings. A name that is not a header name, a
// value that is not a header value, and two names that differ only in case are
// errors: the second would silently replace the first.
func parseMetadata(dec *json.Decoder) ([][2]string, error) {
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, errMalformedOpen
	}
	var out [][2]string
	for dec.More() {
		name, err := dec.Token()
		value, err2 := dec.Token()
		n, ok := name.(string)
		v, ok2 := value.(string)
		if err != nil || err2 != nil || !ok || !ok2 || !headerName(n) || !headerValue([]byte(v)) {
			return nil, errMalformedOpen
		}
		for _, have := range out {
			if strings.EqualFold(have[0], n) {
				return nil, errMalformedOpen
			}
		}
		out = append(out, [2]string{n, v})
	}
	if _, err := dec.Token(); err != nil {
		return nil, errMalformedOpen
	}
	return out, nil
}

// headerName reports whether s is a header name: a token (RFC 9110 5.6.2).
func headerName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

// forbiddenMetadata returns the first name of the metadata that describes the
// connection and not the call (protocol 6.5.3) in lower case, or "".
func forbiddenMetadata(metadata [][2]string) string {
	for _, m := range metadata {
		name := strings.ToLower(m[0])
		switch {
		case hopByHop[name], strings.HasPrefix(name, "sec-"), strings.HasPrefix(name, "x-forwarded-"):
			return name
		}
		switch name {
		case "host", "origin", "cookie", "forwarded", "x-real-ip":
			return name
		}
	}
	return ""
}

// channelRequest is the request the call of a channel is made from: the upgrade
// request as it stands, with the path and query of the open in place of its own
// and the metadata laid over its headers, a name replacing the header of that
// name. ctx ends with the call.
func (c *chanConn) channelRequest(ctx context.Context, o *openFrame, u *url.URL) *http.Request {
	r := c.base.WithContext(ctx)
	r.URL, r.RequestURI = u, o.path
	r.Header = c.base.Header.Clone()
	for _, m := range o.metadata {
		r.Header.Set(m[0], m[1])
	}
	return r
}
