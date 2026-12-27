package wire

import "errors"

// ErrCOBS is returned by [DecodeCOBS] for a zero byte anywhere in its input, a
// code byte that runs past the end, or a zero code.
var ErrCOBS = errors.New("link/wire: bad COBS input")

// AppendCOBS appends the canonical COBS encoding of src to dst, without the
// delimiter (spec.md section 4.4). The result has no zero byte.
func AppendCOBS(dst, src []byte) []byte { return dst }

// DecodeCOBS appends the decoding of src to dst. It accepts every input the
// rules of spec.md section 4.4 accept, non-canonical ones included.
func DecodeCOBS(dst, src []byte) ([]byte, error) { return dst, ErrNotImplemented }

// AppendFrame appends the stream frame of content: COBS(content) and the
// delimiter, preceded by one extra zero byte when lead is true (the first frame
// after the transport came up, or a frame taken 100 ms or more after the last).
func AppendFrame(dst, content []byte, lead bool) []byte { return dst }
