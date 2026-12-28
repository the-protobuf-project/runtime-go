package report

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The names that docs/benchmarks-format.md, sections 2 and 3, lists for each object.
var (
	topKeys     = []string{"format", "run", "machine", "software", "config", "results", "notes"}
	runKeys     = []string{"run_id", "started_utc", "finished_utc", "host_label", "command", "role"}
	machineKeys = []string{"model", "chip", "cores_performance", "cores_efficiency", "memory_bytes", "os", "kernel", "power", "low_power_mode",
		"thermal_before", "thermal_after", "load_1min_start", "clock_name", "clock_resolution_ns", "clock_cost_ns"}
	softwareKeys = []string{"link_commit", "runtime", "toolchain", "build_flags", "release_check", "codec", "bench_proto_sha256", "link_lock_sha256", "peer", "baseline"}
	configKeys   = []string{"max_packet", "max_message", "channels", "max_calls", "tx_slots", "rx_slots", "frag_window", "stream_window", "ack_timeout_ms", "retries", "transport_facts"}
	entryKeys    = []string{"case", "layer", "transport", "transport_label", "fake", "unit_bytes", "role", "pair_id", "host_runtime", "device_runtime",
		"data_len_bytes", "request_bytes", "reply_bytes", "in_flight", "in_flight_max_seen", "reading_period_ms", "variant", "valid", "invalid_reason",
		"warm", "noisy", "runs", "calls_per_run", "warmup_calls", "pilot_p50_us", "rtt_p50_us", "rtt_p90_us", "rtt_p99_us", "rtt_max_us", "rtt_worst_us",
		"spread_pct", "calls_per_s", "payload_bytes_per_s", "items_per_s", "first_item_us", "encode_ns", "decode_ns", "calls_total", "tx_bytes_total",
		"tx_units_total", "rx_bytes_total", "rx_units_total", "allocs_per_call", "alloc_bytes_per_call", "alloc_method", "counters", "over_100ms",
		"slow_calls", "code_size", "notes"}
)

// keys returns the names of the members of a JSON object.
func keys(t *testing.T, v any) map[string]json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]json.RawMessage{}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func has(t *testing.T, what string, got map[string]json.RawMessage, want []string) {
	t.Helper()
	for _, k := range want {
		if _, ok := got[k]; !ok {
			t.Errorf("%s has no field %q, which the format lists", what, k)
		}
	}
	for k := range got {
		if !slices.Contains(want, k) && k != "missing" && k != "rtt_histogram_us" && k != "messages_per_s" && k != "delivered_by" {
			t.Errorf("%s has the field %q, which the format does not list", what, k)
		}
	}
}

func TestTheJSONHasTheFieldsOfTheFormatAndNoOthers(t *testing.T) {
	d := Doc{Format: Format, Results: []Entry{{}}}
	top := keys(t, d)
	has(t, "the file", top, topKeys)
	has(t, "run", keys(t, d.Run), runKeys)
	has(t, "machine", keys(t, d.Machine), machineKeys)
	has(t, "software", keys(t, d.Software), softwareKeys)
	has(t, "config", keys(t, d.Config), configKeys)
	has(t, "an entry", keys(t, d.Results[0]), entryKeys)
	if Format != "tpp-link-bench/1" {
		t.Errorf("format = %q", Format)
	}
}

func TestANumberThatIsNotTakenIsNullAndNeverZero(t *testing.T) {
	m := keys(t, Entry{})
	for _, k := range []string{"rtt_p50_us", "items_per_s", "encode_ns", "tx_bytes_total", "allocs_per_call", "over_100ms", "invalid_reason"} {
		if string(m[k]) != "null" {
			t.Errorf("%s of an empty entry is %s, want null", k, m[k])
		}
	}
}

func TestWriteLeavesOneCompleteFileAndNoTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.json")
	if err := Write(path, &Doc{Format: Format, Results: []Entry{{Case: "echo.8"}}}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || !strings.HasSuffix(string(b), "}\n") {
		t.Fatalf("read: %v, ends with %q", err, b[max(0, len(b)-3):])
	}
	var back Doc
	if err := json.Unmarshal(b, &back); err != nil || back.Results[0].Case != "echo.8" {
		t.Fatalf("the file does not read back: %v", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("the folder holds %d files, want only the result", len(entries))
	}
}

func TestANumberThatIsNotFiniteIsRefusedAndWritesNothing(t *testing.T) {
	dir := t.TempDir()
	bad := math.Inf(1)
	err := Write(filepath.Join(dir, "a.json"), &Doc{Results: []Entry{{Worst: &bad}}})
	if err == nil {
		t.Fatal("infinity was written")
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("a refused file left %d files behind", len(entries))
	}
}

func TestReadMachineGivesTheClockFacts(t *testing.T) {
	m := ReadMachine()
	if m.ClockResNS <= 0 || m.ClockCostNS <= 0 || m.ClockCostNS > 10000 {
		t.Errorf("clock resolution %v ns, cost %v ns", m.ClockResNS, m.ClockCostNS)
	}
	if m.Kernel == "" || m.ThermalBefore == "" {
		t.Errorf("kernel %q, thermal %q", m.Kernel, m.ThermalBefore)
	}
}
