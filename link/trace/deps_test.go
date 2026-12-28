package trace_test

import (
	"os/exec"
	"strings"
	"testing"
)

// T10: the link module, with its tracing, depends on no telemetry package and no SDK: that is what the adapter's module
// of its own is for. The packages of link and link/trace, with everything they import, are listed and searched.
func TestTheLinkDependsOnNoTelemetry(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", "github.com/the-protobuf-project/runtime-go/link", ".").CombinedOutput()
	if err != nil {
		t.Skipf("go list: %v: %s", err, out)
	}
	for _, p := range strings.Fields(string(out)) {
		for _, bad := range []string{"telemetry", "observability", "opentelemetry"} {
			if strings.Contains(p, bad) {
				t.Errorf("the link imports %s", p)
			}
		}
	}
	if !strings.Contains(string(out), "link/trace") {
		t.Errorf("go list did not list the link: %s", out)
	}
}
