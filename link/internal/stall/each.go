package stall

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Env reads a number from the environment, or def.
func Env(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// Each runs [Run] over two open links once for each reading period of the
// runs of link#22 (none, 250 ms, 10 ms) with STALL_CALLS calls, logs one row
// for each, and returns the rows. It skips the test when STALL_CALLS is not set.
func Each(t testing.TB, ctx context.Context, pair string, host, dev link.Link) []Result {
	t.Helper()
	n := Env("STALL_CALLS", 0)
	if n == 0 {
		t.Skip("STALL_CALLS is not set")
	}
	var rows []Result
	for _, p := range []time.Duration{0, 250 * time.Millisecond, 10 * time.Millisecond} {
		r, err := Run(ctx, pair, host, dev, n, p)
		if err != nil {
			t.Fatalf("period %v: %v", p, err)
		}
		t.Log("ROW " + r.String())
		rows = append(rows, r)
	}
	return rows
}
