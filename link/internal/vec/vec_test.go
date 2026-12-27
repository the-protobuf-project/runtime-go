package vec

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// vectorDir is testdata/vectors, or the folder in LINK_VECTORS.
func vectorDir() (dir string, override bool) {
	if d := os.Getenv("LINK_VECTORS"); d != "" {
		return d, true
	}
	return filepath.Join("..", "..", "testdata", "vectors"), false
}

var summaries []Summary // filled by TestVectors, printed by TestMain

// TestMain prints the table after the tests (visible with -v), and writes the
// status report for the engine when LINK_VEC_REPORT names a file.
func TestMain(m *testing.M) {
	code := m.Run()
	if len(summaries) > 0 {
		fmt.Print("\n" + Table(summaries))
		if p := os.Getenv("LINK_VEC_REPORT"); p != "" {
			if err := os.WriteFile(p, []byte(StatusMarkdown(summaries)), 0o644); err != nil {
				fmt.Println("vector status:", err)
				code = 1
			}
		}
	}
	os.Exit(code)
}

func TestChecksums(t *testing.T) {
	dir, override := vectorDir()
	if override {
		t.Skip("LINK_VECTORS is set: the checksum list belongs to testdata/vectors")
	}
	if err := VerifySums(dir); err != nil {
		t.Fatal(err)
	}
	if files, _ := Files(dir); len(files) != 16 {
		t.Fatalf("%d vector files, want 16", len(files))
	}
}

func TestParseAll(t *testing.T) {
	dir, _ := vectorDir()
	files, err := Files(dir)
	if err != nil || len(files) == 0 {
		t.Fatalf("no vector files in %s: %v", dir, err)
	}
	total := 0
	for _, p := range files {
		cases, err := ParseFile(p)
		if err != nil {
			t.Errorf("%v", err)
		}
		total += len(cases)
	}
	if _, override := vectorDir(); !override && total != 1665 {
		t.Errorf("%d cases in all, want 1665", total)
	}
}

// TestVectors runs every case, one subtest for each, named file/case. A case
// that needs security, or that reaches a core function with no body yet, is
// skipped with its reason; every other case must pass.
func TestVectors(t *testing.T) {
	dir, _ := vectorDir()
	files, _ := Files(dir)
	for _, p := range files {
		cases, err := ParseFile(p)
		if err != nil {
			t.Errorf("%v", err)
			continue
		}
		s := Summary{File: filepath.Base(p), Cases: len(cases)}
		stem := s.File[:len(s.File)-len(".linkvec")]
		for _, c := range cases {
			err := Run(c)
			s.Add(err)
			t.Run(stem+"/"+c.Name, func(t *testing.T) {
				if reason, ok := IsSkip(err); ok {
					t.Skip(reason)
				} else if err != nil {
					t.Error(err)
				}
			})
		}
		summaries = append(summaries, s)
	}
}
