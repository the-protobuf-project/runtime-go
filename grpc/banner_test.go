//go:build !runtime_plainbanner

package grpc

import (
	"bytes"
	"strings"
	"testing"

	"github.com/fatih/color"
)

func TestRenderBanner_Default(t *testing.T) {
	prev := color.NoColor
	color.NoColor = true
	t.Cleanup(func() { color.NoColor = prev })

	f := bannerTestServer().bannerFacts(bannerTestEndpoints())
	var buf bytes.Buffer
	renderBanner(&buf, f)
	out := buf.String()

	assertBannerFacts(t, out, f)
	// The name is drawn as ASCII art, several lines tall, not printed as text.
	if first := strings.SplitN(out, "\n", 2)[0]; strings.Contains(first, "fleet") || strings.TrimSpace(first) == "" {
		t.Errorf("first line %q is not ASCII art of the name", first)
	}
	if !strings.Contains(out, "│") && !strings.Contains(out, "|") {
		t.Errorf("no table borders in the default banner:\n%s", out)
	}
}
