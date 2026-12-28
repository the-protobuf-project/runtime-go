// Package report holds the result format of the benchmarks, tpp-link-bench/1
// (docs/benchmarks-format.md of the link repository): the types of the JSON, the facts about
// the machine, and the writing of a file that leaves no half file behind.
package report

import "github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"

// Format is the value of the field format.
const Format = "tpp-link-bench/1"

// Doc is one result file: one process and one run of the program.
type Doc struct {
	Format   string   `json:"format"`
	Run      Run      `json:"run"`
	Machine  Machine  `json:"machine"`
	Software Software `json:"software"`
	Config   Config   `json:"config"`
	Results  []Entry  `json:"results"`
	Notes    []string `json:"notes"`
}

// Run says who ran what and when.
type Run struct {
	RunID       string `json:"run_id"`
	StartedUTC  string `json:"started_utc"`
	FinishedUTC string `json:"finished_utc"`
	HostLabel   string `json:"host_label"`
	Command     string `json:"command"`
	Role        string `json:"role"`
	DeliveredBy string `json:"delivered_by,omitempty"`
}

// Software is what ran: the commits, the toolchain, the flags, the codec and the baselines.
type Software struct {
	LinkCommit   string     `json:"link_commit"`
	Runtime      Runtime    `json:"runtime"`
	Toolchain    Toolchain  `json:"toolchain"`
	BuildFlags   string     `json:"build_flags"`
	ReleaseCheck bool       `json:"release_check"`
	Codec        NameVer    `json:"codec"`
	BenchProto   string     `json:"bench_proto_sha256"`
	LinkLock     string     `json:"link_lock_sha256"`
	Peer         *Peer      `json:"peer"`
	Baseline     []Baseline `json:"baseline"`
}

// Runtime names the runtime repository, its commit and whether the tree had changes.
type Runtime struct {
	Name   string `json:"name"`
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
}

// Toolchain is the compiler and its version.
type Toolchain struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// NameVer is a library and its version.
type NameVer struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Peer is the other end of a pair: its runtime and toolchain.
type Peer struct {
	Runtime   string `json:"runtime"`
	Toolchain string `json:"toolchain"`
}

// Baseline names a baseline layer, its library, version and generator (benchmarks-transports.md, section 7).
type Baseline struct {
	Layer     string `json:"layer"`
	Name      string `json:"name"`
	Version   string `json:"version"`
	Generator string `json:"generator"`
}

// Config is the Link configuration of this end, as the format lists it.
type Config struct {
	MaxPacket      int      `json:"max_packet"`
	MaxMessage     int      `json:"max_message"`
	Channels       int      `json:"channels"`
	MaxCalls       int      `json:"max_calls"`
	TxSlots        int      `json:"tx_slots"`
	RxSlots        int      `json:"rx_slots"`
	FragWindow     int      `json:"frag_window"`
	StreamWindow   int      `json:"stream_window"`
	AckTimeoutMS   int      `json:"ack_timeout_ms"`
	Retries        int      `json:"retries"`
	TransportFacts []string `json:"transport_facts"`
}

// Counters are the differences of the counters of the core over the measured phase.
type Counters struct {
	Retransmits  int64 `json:"retransmits"`
	WouldBlock   int64 `json:"would_block"`
	SessionsLost int64 `json:"sessions_lost"`
	Refused      int64 `json:"refused"`
}

// SlowCall is one call above 100 ms of case R.
type SlowCall struct {
	N      int     `json:"n"`
	AtMS   float64 `json:"at_ms"`
	TookMS float64 `json:"took_ms"`
}

// Entry is one result: one case at one layer on one transport (the fields of section 3 of the format).
// A field that the layer or case does not take is null.
type Entry struct {
	Case          string `json:"case"`
	Layer         string `json:"layer"`
	Transport     string `json:"transport"`
	Label         string `json:"transport_label"`
	Fake          bool   `json:"fake"`
	UnitBytes     int    `json:"unit_bytes"`
	Role          string `json:"role"`
	PairID        string `json:"pair_id"`
	HostRuntime   string `json:"host_runtime"`
	DeviceRuntime string `json:"device_runtime"`
	DataLen       int    `json:"data_len_bytes"`
	RequestBytes  int    `json:"request_bytes"`
	ReplyBytes    int    `json:"reply_bytes"`
	InFlight      int    `json:"in_flight"`
	InFlightSeen  int    `json:"in_flight_max_seen"`
	ReadingPeriod int    `json:"reading_period_ms"`
	Variant       string `json:"variant"`

	Valid         bool    `json:"valid"`
	InvalidReason *string `json:"invalid_reason"`
	Warm          bool    `json:"warm"`
	Noisy         bool    `json:"noisy"`
	Runs          int     `json:"runs"`
	CallsPerRun   int     `json:"calls_per_run"`
	WarmupCalls   int     `json:"warmup_calls"`
	PilotP50      float64 `json:"pilot_p50_us"`

	P50          *stats.Stat  `json:"rtt_p50_us"`
	P90          *stats.Stat  `json:"rtt_p90_us"`
	P99          *stats.Stat  `json:"rtt_p99_us"`
	Max          *stats.Stat  `json:"rtt_max_us"`
	Worst        *float64     `json:"rtt_worst_us"`
	SpreadPct    *float64     `json:"spread_pct"`
	CallsPerS    *stats.Stat  `json:"calls_per_s"`
	MessagesPerS *stats.Stat  `json:"messages_per_s,omitempty"`
	BytesPerS    *stats.Stat  `json:"payload_bytes_per_s"`
	ItemsPerS    *stats.Stat  `json:"items_per_s"`
	FirstItem    *stats.Stat  `json:"first_item_us"`
	EncodeNS     *stats.Stat  `json:"encode_ns"`
	DecodeNS     *stats.Stat  `json:"decode_ns"`
	CallsTotal   int64        `json:"calls_total"`
	TxBytes      *int64       `json:"tx_bytes_total"`
	TxUnits      *int64       `json:"tx_units_total"`
	RxBytes      *int64       `json:"rx_bytes_total"`
	RxUnits      *int64       `json:"rx_units_total"`
	Allocs       *float64     `json:"allocs_per_call"`
	AllocBytes   *float64     `json:"alloc_bytes_per_call"`
	AllocMethod  string       `json:"alloc_method"`
	Counters     Counters     `json:"counters"`
	Over100ms    *int         `json:"over_100ms"`
	SlowCalls    []SlowCall   `json:"slow_calls"`
	Histogram    [][2]float64 `json:"rtt_histogram_us,omitempty"`
	CodeSize     any          `json:"code_size"`
	Notes        []string     `json:"notes"`
}
