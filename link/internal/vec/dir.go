package vec

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// SumsFile is the checksum list that sits next to the vector files; the sync
// script tools/sync-vectors.sh writes it.
const SumsFile = "SHA256SUMS"

// Files lists the .linkvec files of dir, sorted by name.
func Files(dir string) ([]string, error) {
	f, err := filepath.Glob(filepath.Join(dir, "*.linkvec"))
	sort.Strings(f)
	return f, err
}

// VerifySums checks the files of dir against its SHA256SUMS: every listed file
// must exist with that hash, and no .linkvec file may be missing from the list.
// The error names every file that differs.
func VerifySums(dir string) error {
	f, err := os.Open(filepath.Join(dir, SumsFile))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	listed := map[string]bool{}
	var bad []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		hash, name, ok := strings.Cut(strings.TrimSpace(sc.Text()), "  ")
		if !ok {
			bad = append(bad, "bad line: "+sc.Text())
			continue
		}
		listed[name] = true
		data, err := os.ReadFile(filepath.Join(dir, name))
		switch sum := sha256.Sum256(data); {
		case err != nil:
			bad = append(bad, name+": missing")
		case hex.EncodeToString(sum[:]) != hash:
			bad = append(bad, name+": changed")
		}
	}
	files, _ := Files(dir)
	for _, p := range files {
		if n := filepath.Base(p); !listed[n] {
			bad = append(bad, n+": not in "+SumsFile)
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("vector files differ from %s (run tools/sync-vectors.sh): %s", SumsFile, strings.Join(bad, "; "))
	}
	return sc.Err()
}

// RunDir runs every .linkvec file of dir and returns one summary for each file.
// The failures of a file are in its summary, one message for each failed case.
func RunDir(dir string) ([]Summary, error) {
	files, err := Files(dir)
	if err != nil {
		return nil, err
	}
	var out []Summary
	for _, p := range files {
		cases, err := ParseFile(p)
		if err != nil {
			return out, err
		}
		s := Summary{File: filepath.Base(p), Cases: len(cases)}
		for i := range cases {
			s.Add(Run(cases[i]))
		}
		out = append(out, s)
	}
	return out, nil
}

// Add counts the outcome of one case: nil passed, a skip, or a failure.
func (s *Summary) Add(err error) {
	if reason, ok := IsSkip(err); ok {
		s.Skipped++
		if reason == SkipSecurity {
			s.SkippedSecurity++
		} else if s.FirstSkip == "" {
			s.FirstSkip = reason
		}
		return
	}
	if err != nil {
		s.Failed++
		s.Failures = append(s.Failures, err.Error())
		return
	}
	s.Passed++
}

// Table prints one line per file: cases, passed, failed and skipped, with the
// reason of the skips, and a total line. Cases = passed + failed + skipped.
func Table(sums []Summary) string {
	var b strings.Builder
	var t Summary
	fmt.Fprintf(&b, "%-28s %6s %6s %6s %7s  %s\n", "file", "cases", "passed", "failed", "skipped", "skipped because")
	for _, s := range sums {
		fmt.Fprintf(&b, "%-28s %6d %6d %6d %7d  %s\n", s.File, s.Cases, s.Passed, s.Failed, s.Skipped, skipWhy(s))
		t.Cases, t.Passed, t.Failed, t.Skipped = t.Cases+s.Cases, t.Passed+s.Passed, t.Failed+s.Failed, t.Skipped+s.Skipped
		t.SkippedSecurity += s.SkippedSecurity
	}
	fmt.Fprintf(&b, "%-28s %6d %6d %6d %7d  %s\n", "total", t.Cases, t.Passed, t.Failed, t.Skipped, skipWhy(t))
	return b.String()
}

func skipWhy(s Summary) string {
	var w []string
	if s.SkippedSecurity > 0 {
		w = append(w, fmt.Sprintf("%d %s", s.SkippedSecurity, SkipSecurity))
	}
	if n := s.Skipped - s.SkippedSecurity; n > 0 {
		w = append(w, fmt.Sprintf("%d %s", n, SkipNotImplemented))
	}
	return strings.Join(w, ", ")
}
