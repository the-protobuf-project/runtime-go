package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUsageMistakesExitWithTwoAndNothingIsWritten(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "x.json")
	for name, args := range map[string][]string{
		"no role":                   {"--out", out},
		"both over udp":             {"--role", "both", "--transport", "udp", "--out", out},
		"no out":                    {"--role", "both"},
		"in flight 3":               {"--role", "both", "--in-flight", "3", "--out", out},
		"size 2000":                 {"--role", "both", "--sizes", "2000", "--out", out},
		"unknown case":              {"--role", "both", "--case", "echo.x", "--out", out},
		"a stream at 8 in flight":   {"--role", "both", "--case", "feed.200", "--in-flight", "8", "--out", out},
		"reading without period":    {"--role", "both", "--case", "echo.12.reading250", "--out", out},
		"a board label":             {"--role", "both", "--delivered-by", "owner-1", "--out", out},
		"a device without pair id":  {"--role", "device", "--transport", "udp", "--out", out},
		"a device on memory":        {"--role", "device", "--transport", "memory", "--pair-id", "p", "--out", out},
		"a device with two layers":  {"--role", "device", "--transport", "udp", "--pair-id", "p", "--layer", "gen", "--layer", "raw", "--case", "echo.8", "--out", out},
		"an unknown variant":        {"--role", "both", "--variant", "fast", "--out", out},
		"memory with a unit of 100": {"--role", "both", "--unit", "100", "--out", out},
		"an unknown layer":          {"--role", "both", "--layer", "size", "--out", out},
		"a stream on a baseline":    {"--role", "both", "--layer", "grpc", "--case", "feed.200", "--out", out},
	} {
		if code, _, errw := runArgs(args...); code != exitUsage || errw == "" {
			t.Errorf("%s: exit %d, stderr %q; want 2 and a reason", name, code, errw)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("a refused run wrote %d files", len(entries))
	}
}

func TestABuildThatIsNotARelease(t *testing.T) {
	var out, errw bytes.Buffer
	code := run([]string{"--role", "both", "--out", filepath.Join(t.TempDir(), "x.json")}, &out, &errw, func() error { return fmt.Errorf("built with -race") })
	if code != exitUsage || out.Len() != 0 || !strings.Contains(errw.String(), "-race") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out.String(), errw.String())
	}
	if err := releaseCheck(); err == nil {
		t.Error("a test binary passed the release check")
	}
}

func TestExpandTheCasesOfAll(t *testing.T) {
	o := &options{cases: list{"all"}, sizes: defaultSizes, inFlight: 1}
	cs, err := expand(o)
	if err != nil || len(cs) != 7 || cs[5].Name() != "feed.200" || cs[6].Name() != "sink.200" {
		t.Errorf("all at 1 in flight = %v, %v", cs, err)
	}
	o.inFlight = 8
	cs, err = expand(o)
	if err != nil || len(cs) != 2 || cs[0].Name() != "echo.12" || cs[1].Name() != "echo.1024" {
		t.Errorf("all at 8 in flight = %v, %v", cs, err)
	}
}
