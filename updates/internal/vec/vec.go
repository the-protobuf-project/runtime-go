package vec

import (
	"bufio"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Case is one line of a vector file.
type Case struct {
	Kind, Name string
	In, Out    map[string]string
	Answer     string // the first word after the arrow
}

// Read reads the cases of the file at path, in order, and fails t when it cannot.
func Read(t testing.TB, path string) []Case {
	t.Helper()
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var out []Case
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<20)
	for s.Scan() {
		if line := strings.TrimSpace(s.Text()); line != "" && line[0] != '#' {
			out = append(out, parse(line))
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func parse(line string) Case {
	left, right, _ := strings.Cut(line, " -> ")
	words := strings.Fields(left)
	c := Case{Kind: words[0], In: pairs(words[1:]), Out: pairs(strings.Fields(right))}
	if len(words) > 1 && !strings.Contains(words[1], "=") {
		c.Name = words[1]
	}
	if w := strings.Fields(right); len(w) > 0 {
		c.Answer = w[0]
	}
	return c
}

func pairs(words []string) map[string]string {
	m := map[string]string{}
	for _, w := range words {
		if k, v, ok := strings.Cut(w, "="); ok {
			m[k] = v
		}
	}
	return m
}

// Hex decodes s; "-" is empty.
func Hex(t testing.TB, s string) []byte {
	t.Helper()
	if s == "-" {
		return nil
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Int reads a decimal number.
func Int(t testing.TB, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
