package main

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
)

// sleepMS waits n milliseconds.
func sleepMS(n int) { time.Sleep(time.Duration(n) * time.Millisecond) }

// runArgs runs the program with args and returns its exit code, its standard output and its standard error. The build is not checked
// for release: a test binary is not one.
func runArgs(args ...string) (int, string, string) {
	var out, errw bytes.Buffer
	code := run(args, &out, &errw, nil)
	return code, out.String(), errw.String()
}

func read(t *testing.T, path string) report.Doc {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var d report.Doc
	if err := json.Unmarshal(b, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// validator runs tools/bench_tables of the link repository on the files, when the repository and python3 are there.
func validator(t *testing.T, files ...string) {
	t.Helper()
	dir, _ := os.Getwd()
	var tool, sample string
	for ; dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		for _, rel := range []string{"embedded/link", "link"} {
			if _, err := os.Stat(filepath.Join(dir, rel, "tools", "bench_tables", "__main__.py")); err == nil {
				tool, sample = filepath.Join(dir, rel, "tools", "bench_tables"), filepath.Join(dir, rel, "tools", "testdata", "bench_sample_readme.md")
			}
		}
	}
	if _, err := exec.LookPath("python3"); err != nil || tool == "" {
		t.Skip("python3 or tools/bench_tables of the link repository not found: the files were not validated")
	}
	readme := filepath.Join(t.TempDir(), "README.md")
	b, err := os.ReadFile(sample)
	if err != nil {
		t.Skip("no sample README")
	}
	if err := os.WriteFile(readme, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if o, err := exec.Command("python3", append([]string{"-I", "-B", tool, readme}, files...)...).CombinedOutput(); err != nil {
		t.Errorf("tools/bench_tables refuses the files: %v: %s", err, o)
	}
}

// freePort returns a UDP port that is free now.
func freePort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}
