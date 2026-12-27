package starter_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// goldenFiles are the files that protoc-gen-link writes for the target go and the
// api service, one run for each role, relative to the folder of a role.
var goldenFiles = []string{
	"acme/thermo/v1/link/thermometer.link.go",
	"link/link.table.go",
}

// linkRepo finds the link repository, which holds the plugin and its golden cases:
// the folder TPP_LINK_REPO names, else embedded/link or link in a parent folder of
// this one. "" when there is none.
func linkRepo(t *testing.T) string {
	t.Helper()
	if d := os.Getenv("TPP_LINK_REPO"); d != "" {
		return d
	}
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for ; dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		for _, rel := range []string{"embedded/link", "link"} {
			c := filepath.Join(dir, rel)
			if _, err := os.Stat(filepath.Join(c, "plugin", "tests", "cases", "go_starter_host")); err == nil {
				return c
			}
		}
	}
	return ""
}

// TestGeneratedCopiesAreTheGoldenFiles fails when a committed copy of the generated
// service code differs, byte for byte, from the golden file of the plugin, and says
// which cp makes them equal. Without the link repository it skips.
func TestGeneratedCopiesAreTheGoldenFiles(t *testing.T) {
	repo := linkRepo(t)
	if repo == "" {
		t.Skip("the link repository was not found (set TPP_LINK_REPO): nothing was compared")
	}
	for _, role := range []string{"host", "device"} {
		for _, f := range goldenFiles {
			golden := filepath.Join(repo, "plugin", "tests", "cases", "go_starter_"+role, "golden", f)
			copyOf := filepath.Join("generated", role, f)
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(copyOf)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("%s differs from %s; to take the golden file: cp %s %s", copyOf, golden, golden, copyOf)
			}
		}
	}
}
