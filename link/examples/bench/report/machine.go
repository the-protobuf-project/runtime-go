package report

import (
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Machine is what the format records about the computer (benchmarks-method.md, section 5).
// A fact that could not be read is left empty or null and named in Missing; no host name, user
// name or address is ever read.
type Machine struct {
	Model         string   `json:"model"`
	Chip          string   `json:"chip"`
	CoresPerf     *int     `json:"cores_performance"`
	CoresEff      *int     `json:"cores_efficiency"`
	MemoryBytes   *int64   `json:"memory_bytes"`
	OS            string   `json:"os"`
	Kernel        string   `json:"kernel"`
	Power         string   `json:"power"`
	LowPowerMode  *bool    `json:"low_power_mode"`
	ThermalBefore string   `json:"thermal_before"`
	ThermalAfter  string   `json:"thermal_after"`
	Load1Start    *float64 `json:"load_1min_start"`
	ClockName     string   `json:"clock_name"`
	ClockResNS    float64  `json:"clock_resolution_ns"`
	ClockCostNS   float64  `json:"clock_cost_ns"`
	Missing       []string `json:"missing,omitempty"`
}

// out runs a command and returns its trimmed output, or "" when it fails.
func out(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// sysctlInt reads an integer sysctl value, nil when there is none.
func sysctlInt(name string) *int64 {
	n, err := strconv.ParseInt(out("sysctl", "-n", name), 10, 64)
	if err != nil {
		return nil
	}
	return &n
}

// ReadMachine reads the facts of the Mac the program runs on, the thermal state as thermal_before
// and the clock facts. ThermalAfter is set by [Machine.ReadThermalAfter].
func ReadMachine() Machine {
	m := Machine{Model: out("sysctl", "-n", "hw.model"), Chip: out("sysctl", "-n", "machdep.cpu.brand_string"),
		Kernel: "Darwin " + out("uname", "-r"), ClockName: "time.Now (CLOCK_UPTIME_RAW reading, monotonic)"}
	if v := sysctlInt("hw.perflevel0.physicalcpu"); v != nil {
		n := int(*v)
		m.CoresPerf = &n
	}
	if v := sysctlInt("hw.perflevel1.physicalcpu"); v != nil {
		n := int(*v)
		m.CoresEff = &n
	}
	m.MemoryBytes = sysctlInt("hw.memsize")
	m.OS = out("sw_vers", "-productName") + " " + out("sw_vers", "-productVersion") + " (" + out("sw_vers", "-buildVersion") + ")"
	batt := out("pmset", "-g", "batt")
	switch {
	case strings.Contains(batt, "AC Power"):
		m.Power = "ac"
	case strings.Contains(batt, "Battery Power"):
		m.Power = "battery"
	}
	if lp := out("pmset", "-g"); lp != "" {
		on := false
		for _, l := range strings.Split(lp, "\n") {
			if f := strings.Fields(l); len(f) == 2 && f[0] == "lowpowermode" {
				on = f[1] == "1"
			}
		}
		m.LowPowerMode = &on
	}
	m.ThermalBefore = Thermal()
	if f := strings.Fields(strings.Trim(out("sysctl", "-n", "vm.loadavg"), "{} ")); len(f) > 0 {
		if v, err := strconv.ParseFloat(f[0], 64); err == nil {
			m.Load1Start = &v
		}
	}
	m.ClockResNS, m.ClockCostNS = ClockFacts()
	for name, ok := range map[string]bool{"model": m.Model != "", "chip": m.Chip != "", "power": m.Power != "", "low_power_mode": m.LowPowerMode != nil,
		"cores": m.CoresPerf != nil, "memory": m.MemoryBytes != nil, "load": m.Load1Start != nil} {
		if !ok {
			m.Missing = append(m.Missing, name)
		}
	}
	return m
}

// Thermal summarises pmset -g therm: "nominal" when no warning is recorded, else the warning text.
func Thermal() string {
	t := out("pmset", "-g", "therm")
	if t == "" {
		return "unknown"
	}
	if strings.Contains(t, "No thermal warning level has been recorded") {
		return "nominal"
	}
	return strings.Join(strings.Fields(strings.ReplaceAll(t, "\n", " ")), " ")
}

// ClockFacts reads the clock 10^6 times in a row and returns the smallest positive difference
// between two reads (the resolution) and the mean cost of one read, both in nanoseconds.
func ClockFacts() (resolutionNS, costNS float64) {
	const n = 1_000_000
	var last time.Time = time.Now()
	start := last
	smallest := time.Hour
	for i := 0; i < n; i++ {
		now := time.Now()
		if d := now.Sub(last); d > 0 && d < smallest {
			smallest = d
		}
		last = now
	}
	return float64(smallest.Nanoseconds()), float64(last.Sub(start).Nanoseconds()) / n
}
