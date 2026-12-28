package isotp_test

import (
	"encoding/hex"
	"os"
	"strconv"
	"strings"
	"testing"
)

const pendingDir = "../../testdata/vectors/pending"

// fnCase is one function line of can.linkvec: "can_x k=v ... -> RESULT".
type fnCase struct {
	name, fn, result string
	args             map[string]string
	line             int
}

// readCases reads every function line of the file, with the name of its case.
func readCases(t *testing.T) (cases []fnCase, names int) {
	t.Helper()
	data, err := os.ReadFile(pendingDir + "/can.linkvec")
	if err != nil {
		t.Fatal(err)
	}
	var name string
	for i, raw := range strings.Split(string(data), "\n") {
		f := strings.Fields(raw)
		switch {
		case len(f) == 2 && f[0] == "case":
			name = f[1]
			names++
		case len(f) > 0 && strings.HasPrefix(f[0], "can_"):
			head, result, _ := strings.Cut(strings.TrimSpace(raw), " -> ")
			c := fnCase{name: name, fn: f[0], result: result, args: map[string]string{}, line: i + 1}
			for _, w := range strings.Fields(head)[1:] {
				k, v, _ := strings.Cut(w, "=")
				c.args[k] = v
			}
			cases = append(cases, c)
		}
	}
	return cases, names
}

// bytes decodes a byte string of the file: hex, or "-" for none.
func (c fnCase) bytes(t *testing.T, key string) []byte {
	t.Helper()
	return unhex(t, c.args[key])
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	if s == "-" {
		return nil
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

// num reads a decimal number of the file.
func (c fnCase) num(t *testing.T, key string) int {
	t.Helper()
	n, err := strconv.Atoi(c.args[key])
	if err != nil {
		t.Fatalf("line %d: %s=%q: %v", c.line, key, c.args[key], err)
	}
	return n
}

// id reads an identifier of the file: hex.
func (c fnCase) id(t *testing.T, key string) uint32 {
	t.Helper()
	n, err := strconv.ParseUint(c.args[key], 16, 32)
	if err != nil {
		t.Fatalf("line %d: %s=%q: %v", c.line, key, c.args[key], err)
	}
	return uint32(n)
}

func up(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	return strings.ToUpper(hex.EncodeToString(b))
}
