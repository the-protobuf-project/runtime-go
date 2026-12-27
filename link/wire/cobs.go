package wire

import "errors"

// ErrCOBS is returned by [DecodeCOBS] for a zero byte anywhere in its input, a
// code byte that runs past the end, or a zero code.
var ErrCOBS = errors.New("link/wire: bad COBS input")

// maxRun is the longest run of non-zero bytes that one COBS block carries.
const maxRun = 254

// EncodedSize returns the largest length of the COBS encoding of n bytes: n plus
// ceil(n/254), and 1 for n = 0 (spec.md section 4.4). It is exact when the
// content has no zero byte; with zero bytes the encoding can be shorter.
func EncodedSize(n int) int {
	if n == 0 {
		return 1
	}
	return n + (n+maxRun-1)/maxRun
}

// AppendCOBS appends the canonical COBS encoding of src to dst, without the
// delimiter (spec.md section 4.4). The result has no zero byte.
func AppendCOBS(dst, src []byte) []byte {
	i := 0
	for {
		run := 0
		for run < maxRun && i+run < len(src) && src[i+run] != 0 {
			run++
		}
		dst = append(dst, byte(run+1))
		dst = append(dst, src[i:i+run]...)
		i += run
		if run == maxRun {
			if i == len(src) {
				return dst
			}
			continue // a zero that follows starts the next block
		}
		if i == len(src) {
			return dst
		}
		i++ // the zero that ends the run, also when it is the last byte
	}
}

// DecodeCOBS appends the decoding of src to dst. It accepts every input the
// rules of spec.md section 4.4 accept, non-canonical ones included. On an
// error it returns dst as it was given.
func DecodeCOBS(dst, src []byte) ([]byte, error) {
	start := len(dst)
	for _, c := range src {
		if c == 0 {
			return dst[:start], ErrCOBS
		}
	}
	for i := 0; i < len(src); {
		code := int(src[i])
		if len(src)-i-1 < code-1 {
			return dst[:start], ErrCOBS
		}
		dst = append(dst, src[i+1:i+code]...)
		i += code
		if code < 255 && i < len(src) {
			dst = append(dst, 0)
		}
	}
	return dst, nil
}

// AppendFrame appends the stream frame of content: COBS(content) and the
// delimiter, preceded by one extra zero byte when lead is true (the first frame
// after the transport came up, or a frame taken 100 ms or more after the last).
func AppendFrame(dst, content []byte, lead bool) []byte {
	if lead {
		dst = append(dst, 0)
	}
	dst = AppendCOBS(dst, content)
	return append(dst, 0)
}
