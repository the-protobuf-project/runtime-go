package main

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
)

// buildSettings returns the settings of the build that the Go toolchain recorded, and the version of a module.
func buildSettings() (settings map[string]string, version func(path string) string) {
	settings = map[string]string{}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return settings, func(string) string { return "unknown" }
	}
	for _, s := range bi.Settings {
		settings[s.Key] = s.Value
	}
	return settings, func(path string) string {
		for _, d := range bi.Deps {
			if d.Path == path {
				return d.Version
			}
		}
		return "unknown"
	}
}

// releaseCheck is the check of benchmarks-method.md, section 1: a Go build has no release mode, so the program refuses
// a build with -race, -cover, -gcflags or -tags, and a build that is not CGO_ENABLED=0.
func releaseCheck() error {
	s, _ := buildSettings()
	if len(s) == 0 {
		return fmt.Errorf("no build information: cannot tell whether the build is a release build")
	}
	for _, k := range []string{"-race", "-cover", "-gcflags", "-tags", "-asan", "-msan"} {
		if v, ok := s[k]; ok && v != "" && v != "false" {
			return fmt.Errorf("the build has %s=%s: only a plain go build is a release build", k, v)
		}
	}
	if v := s["CGO_ENABLED"]; v != "0" {
		return fmt.Errorf("CGO_ENABLED is %q: build with CGO_ENABLED=0", v)
	}
	return nil
}

// flagsString lists the build flags that were really used, as one string.
func flagsString() string {
	s, _ := buildSettings()
	parts := []string{"go build", "CGO_ENABLED=" + s["CGO_ENABLED"], "GOARCH=" + s["GOARCH"], "GOOS=" + s["GOOS"],
		fmt.Sprintf("GOMAXPROCS=%d", runtime.GOMAXPROCS(0)), "GOGC=default"}
	if v := s["-ldflags"]; v != "" {
		parts = append(parts, "-ldflags="+v)
	}
	return strings.Join(parts, " ")
}

// newDoc starts a result file: the run, the machine, the software and the notes that every file of this program carries.
func newDoc(o *options, started time.Time, releaseOK bool) *report.Doc {
	_, ver := buildSettings()
	d := &report.Doc{Format: report.Format, Machine: report.ReadMachine(), Notes: []string{}}
	d.Run = report.Run{RunID: started.UTC().Format("2006-01-02T15-04-05Z") + "-go-" + jsonTransport(o.transport) + "-" + o.role + "-" + o.pairID,
		StartedUTC: started.UTC().Format(time.RFC3339), HostLabel: o.label, Command: o.command, Role: o.role}
	d.Software = report.Software{LinkCommit: o.linkCommit, Runtime: report.Runtime{Name: "runtime-go", Commit: o.runtimeCommit, Dirty: o.runtimeDirty},
		Toolchain: report.Toolchain{Name: "go", Version: runtime.Version()}, BuildFlags: flagsString(), ReleaseCheck: releaseOK,
		Codec:      report.NameVer{Name: "google.golang.org/protobuf", Version: ver("google.golang.org/protobuf")},
		BenchProto: o.protoSHA, LinkLock: o.lockSHA, Baseline: []report.Baseline{}}
	if o.role != "both" {
		d.Software.Peer = &report.Peer{Runtime: "go", Toolchain: runtime.Version()}
	}
	if len(d.Machine.Missing) > 0 {
		d.Notes = append(d.Notes, "machine facts that could not be read: "+strings.Join(d.Machine.Missing, ", "))
	}
	return d
}

// finish stamps the end of the run and the thermal state after it.
func finish(d *report.Doc) {
	d.Run.FinishedUTC = time.Now().UTC().Format(time.RFC3339)
	d.Machine.ThermalAfter = report.Thermal()
}
