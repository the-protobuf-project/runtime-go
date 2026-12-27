package vec

import (
	"bytes"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// fnKeywords are the function cases of the frame layer.
var fnKeywords = map[string]bool{"crc": true, "cobs_encode": true, "cobs_decode": true}

// parseFnCase turns a case that holds one function line into a case that calls
// package wire directly.
func parseFnCase(file string, c Case, b block, rest []line) (Case, error) {
	l := rest[0]
	if len(rest) != 1 {
		return c, &ParseError{file, rest[1].no, "a function case holds one function line and no steps"}
	}
	for _, h := range b.body {
		if h.tokens[0] == "link" || h.tokens[0] == "ignore" {
			return c, &ParseError{file, h.no, "a function case has no link and no ignore line"}
		}
	}
	fn, err := parseFn(l.tokens)
	if err != nil {
		return c, &ParseError{file, l.no, fmt.Sprintf("%v in '%s'", err, l.raw)}
	}
	c.Fn, c.FnText = fn, l.raw
	return c, nil
}

func parseFn(t []string) (func() error, error) {
	front, back, ok := splitArrow(t[1:])
	if !ok || len(back) != 1 {
		return nil, fmt.Errorf("expected '-> RESULT'")
	}
	switch t[0] {
	case "crc":
		kv, err := keyValues(front)
		if err != nil {
			return nil, err
		}
		prefix, e1 := hexBytes(kv.need("prefix"))
		packet, e2 := hexBytes(kv.need("packet"))
		want, e3 := hex32(back[0])
		if err := firstErr(e1, e2, e3, kv.done()); err != nil {
			return nil, err
		}
		return func() error {
			if got := wire.Checksum(prefix, packet); got != want {
				return fmt.Errorf("crc: expected %08X, got %08X", want, got)
			}
			return nil
		}, nil
	case "cobs_encode":
		in, wantEnc, err := fnArgs(front, back)
		if err != nil {
			return nil, err
		}
		return func() error {
			if got := wire.AppendCOBS(nil, in); !bytes.Equal(got, wantEnc) {
				return fmt.Errorf("cobs_encode: %s", explain(wantEnc, got))
			}
			return nil
		}, nil
	}
	return cobsDecodeFn(front, back)
}

func cobsDecodeFn(front, back []string) (func() error, error) {
	if len(front) != 1 {
		return nil, fmt.Errorf("expected one byte string before '->'")
	}
	in, err := hexBytes(front[0])
	if err != nil {
		return nil, err
	}
	var want []byte
	if back[0] != "ERROR" {
		if want, err = hexBytes(back[0]); err != nil {
			return nil, err
		}
	}
	return func() error {
		got, err := wire.DecodeCOBS(nil, in)
		switch {
		case back[0] == "ERROR" && err == nil:
			return fmt.Errorf("cobs_decode: expected ERROR, got %s", show(got))
		case back[0] != "ERROR" && err != nil:
			return fmt.Errorf("cobs_decode: expected %s, got ERROR", show(want))
		case err == nil && !bytes.Equal(got, want):
			return fmt.Errorf("cobs_decode: %s", explain(want, got))
		}
		return nil
	}, nil
}

func fnArgs(front, back []string) (in, want []byte, err error) {
	if len(front) != 1 {
		return nil, nil, fmt.Errorf("expected one byte string before '->'")
	}
	if in, err = hexBytes(front[0]); err != nil {
		return nil, nil, err
	}
	want, err = hexBytes(back[0])
	return in, want, err
}

func firstErr(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}
