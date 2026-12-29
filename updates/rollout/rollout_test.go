package rollout_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/updates"
	"github.com/the-protobuf-project/runtime-go/updates/internal/vec"
	"github.com/the-protobuf-project/runtime-go/updates/rollout"
)

// input builds the input of a decide case from its keys.
func input(t *testing.T, k map[string]string) rollout.Input {
	t.Helper()
	n := func(key string) int64 { return vec.Int(t, k[key]) }
	id := func(key string) [16]byte { return [16]byte(vec.Hex(t, k[key])) }
	version := func(key string) updates.Version {
		v, err := updates.ParseVersion(k[key])
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	text := func(key string) string {
		if k[key] == "-" {
			return ""
		}
		return k[key]
	}
	list := func(key string) []string {
		if k[key] == "-" {
			return nil
		}
		return strings.Split(k[key], ",")
	}
	pair := func(s string) (a, b int64) {
		x, y, _ := strings.Cut(s, ":")
		return vec.Int(t, x), vec.Int(t, y)
	}
	rule := func(key string) rollout.Rule {
		a, b := pair(k[key])
		return rollout.Rule{MinSample: uint32(a), MaxFailures: int(b)}
	}
	parts := list("pol_stages")
	stages := make([]rollout.Stage, 0, len(parts))
	for _, s := range parts {
		at, share := pair(s)
		stages = append(stages, rollout.Stage{At: at, Share: int(share)})
	}
	return rollout.Input{
		Device: rollout.Device{ID: text("dev_id"), Product: id("dev_product"), Hardware: int(n("dev_hw_rev")), Running: version("dev_running"), SecurityVersion: uint32(n("dev_floor")),
			Audience: id("dev_audience"), Groups: list("dev_groups"), Failures: uint32(n("dev_failures")), LastFailure: n("dev_last_failure_s")},
		Release: rollout.Release{ID: text("rel_id"), Withdrawn: k["rel_withdrawn"] == "1", Manifest: updates.Manifest{Version: version("rel_version"), MinVersion: version("rel_min_current"),
			SecurityVersion: uint32(n("rel_security_version")), Hardware: uint32(n("rel_hw_mask")), Product: id("rel_product"), Audience: id("rel_audience")}},
		Policy: rollout.Policy{Salt: text("pol_salt"), TestGroups: list("pol_test_groups"), OnlyGroups: list("pol_only_groups"), DenyGroups: list("pol_deny_groups"), Stages: stages,
			Paused: k["pol_paused"] == "1", MaxAttempts: int(n("pol_max_attempts")), RetryBackoff: n("pol_retry_backoff_s"), Pause: rule("pol_pause_rule"), Stop: rule("pol_stop_rule")},
		Fleet: rollout.Fleet{Ended: uint32(n("fleet_ended")), Failed: uint32(n("fleet_failed"))},
		Now:   n("now_s"),
	}
}

// TestVectors runs every case of rollout.vec: 52 buckets and 142 decisions.
func TestVectors(t *testing.T) {
	base := map[string]string{}
	buckets, decisions := 0, 0
	for _, c := range vec.Read(t, "testdata/rollout.vec") {
		switch c.Kind {
		case "base":
			base = c.In
		case "bucket":
			buckets++
			if got := rollout.Bucket(string(vec.Hex(t, c.In["salt"])), string(vec.Hex(t, c.In["device"]))); int64(got) != vec.Int(t, c.Out["bucket"]) {
				t.Errorf("%s: bucket %d, want %s", c.Name, got, c.Out["bucket"])
			}
		case "decide":
			decisions++
			k := maps.Clone(base)
			maps.Copy(k, c.In)
			d := rollout.Decide(input(t, k))
			bit := map[bool]int{true: 1}
			got := fmt.Sprintf("offer=%d reason=%s bucket=%d next=%d stop=%d", bit[d.Offer], d.Reason, d.Bucket, d.Next, bit[d.SuggestStop])
			want := fmt.Sprintf("offer=%s reason=%s bucket=%s next=%s stop=%s", c.Out["offer"], c.Out["reason"], c.Out["bucket"], c.Out["next"], c.Out["stop"])
			if got != want {
				t.Errorf("%s:\n got %s\nwant %s", c.Name, got, want)
			}
		}
	}
	if buckets != 52 || decisions != 142 {
		t.Errorf("%d buckets and %d decisions ran, want 52 and 142", buckets, decisions)
	}
}

// TestShareOnlyAddsDevices checks that a larger share keeps every device of a smaller one, and that a tenth of 100000 ids is about a tenth.
func TestShareOnlyAddsDevices(t *testing.T) {
	small, large := 0, 0
	for i := range 100000 {
		b := rollout.Bucket("rel-1", fmt.Sprintf("dev-%d", i))
		if b < 1000 {
			small++
		}
		if b < 2000 {
			large++
		}
	}
	if small < 10000-475 || small > 10000+475 || large < small {
		t.Errorf("%d devices of 100000 are in a tenth, and %d in a fifth", small, large)
	}
}
