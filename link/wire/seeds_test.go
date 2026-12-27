package wire

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// vectorSeeds adds the bytes of every rx and tx step of the shared vector files
// bad_input, frame, stream and crc_binding to a fuzz target, so that the
// corpus starts from the cases that the specification names.
func vectorSeeds(f *testing.F, add func([]byte)) {
	for _, name := range []string{"bad_input", "stream", "crc_binding", "fragments"} {
		data, err := os.ReadFile(filepath.Join("..", "testdata", "vectors", name+".linkvec"))
		if err != nil {
			f.Logf("no seeds from %s: %v", name, err)
			continue
		}
		for _, l := range strings.Split(string(data), "\n") {
			if t := strings.Fields(l); len(t) == 2 && (t[0] == "rx" || t[0] == "tx") {
				add(hx(f, t[1]))
			}
		}
	}
}
