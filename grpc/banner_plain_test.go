//go:build runtime_plainbanner

package grpc

import (
	"bytes"
	"strings"
	"testing"
)

func TestRenderBanner_Plain(t *testing.T) {
	f := bannerTestServer().bannerFacts(bannerTestEndpoints())
	var buf bytes.Buffer
	renderBanner(&buf, f)
	out := buf.String()

	assertBannerFacts(t, out, f)
	lines := strings.Split(out, "\n")
	if lines[0] != "fleet" {
		t.Errorf("first line = %q, want the service name", lines[0])
	}
	if strings.Contains(out, "\x1b[") {
		t.Errorf("plain banner has ANSI escapes:\n%q", out)
	}
	// Columns line up: every row's address starts where the header's does.
	col := strings.Index(lines[4], "ADDRESS")
	for _, l := range lines[5 : 5+len(f.Rows)] {
		if !strings.Contains(l[col:], ":") || l[col-1] != ' ' {
			t.Errorf("row %q is not aligned to column %d", l, col)
		}
	}
	// A section is named once, on its first row.
	if n := strings.Count(out, "gRPC  "); n != 1 {
		t.Errorf("gRPC section named %d times, want 1:\n%s", n, out)
	}
}
