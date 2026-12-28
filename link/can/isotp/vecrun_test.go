package isotp_test

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
	"github.com/the-protobuf-project/runtime-go/link/internal/vec"
)

// canon sorts the names after "ctr=": the counters are compared as a multiset.
func canon(s string) string {
	head, ctr, ok := strings.Cut(s, "ctr=")
	if !ok || ctr == "-" {
		return s
	}
	v := strings.Split(ctr, ",")
	sort.Strings(v)
	return head + "ctr=" + strings.Join(v, ",")
}

// ids runs the functions of the identifiers and sizes.
func ids(t *testing.T, c fnCase) string {
	n := func(k string) int { return c.num(t, k) }
	switch c.fn {
	case "can_fc":
		if err := isotp.CheckFC(n("bs"), n("stmin")); err != nil {
			return invalid
		}
		fc := isotp.FCMake(n("bs"), n("stmin"))
		return up(fc[:])
	case "can_id_fixed":
		if err := isotp.CheckFixed(n("p"), n("ta"), n("sa")); err != nil {
			return invalid
		}
		return fmt.Sprintf("%08X", isotp.IDFixed(n("p"), n("ta"), n("sa")))
	case "can_id_pair":
		if err := isotp.CheckPair(n("own"), n("peer"), n("p"), n("q")); err != nil {
			return invalid
		}
		return fmt.Sprintf("tx=%08X rx=%08X", isotp.IDFixed(n("p"), n("peer"), n("own")), isotp.IDFixed(n("q"), n("own"), n("peer")))
	case "can_id_accept":
		if err := isotp.CheckPair(n("own"), n("peer"), 0, 0); err != nil {
			return invalid
		}
		if isotp.IDAccept(n("own"), n("peer"), c.id(t, "id")) {
			return "yes"
		}
		return "no"
	case "can_id_explicit":
		if err := isotp.CheckExplicit(c.id(t, "tx"), c.id(t, "rx"), n("bits")); err != nil {
			return invalid
		}
		return "ok"
	case "can_max_packet", "can_unit_size":
		if err := isotp.CheckUnit(n("u")); err != nil {
			return invalid
		}
		if c.fn == "can_max_packet" {
			return strconv.Itoa(isotp.MaxPacket(n("u")))
		}
		return strconv.Itoa(isotp.UnitSize(n("u"), n("peer")))
	}
	return "unknown function " + c.fn
}

func run(t *testing.T, c fnCase) string {
	switch c.fn {
	case "can_fd_len":
		return strconv.Itoa(isotp.FdLen(c.num(t, "n")))
	case "can_split":
		return split(t, c)
	case "can_shape":
		return shape(t, c)
	case "can_rx":
		return rx(t, c)
	case "can_fc_parse":
		return fcParse(t, c)
	case "can_fc_seq":
		return fcSeq(t, c)
	}
	return ids(t, c)
}

// TestFunctionVectors runs every function case of pending/can.linkvec: none is skipped.
func TestFunctionVectors(t *testing.T) {
	if err := vec.VerifySums(pendingDir); err != nil {
		t.Fatal(err)
	}
	cases, files := readCases(t)
	count, failed := map[string]int{}, 0
	for _, c := range cases {
		count[c.fn]++
		if got := run(t, c); canon(got) != canon(c.result) {
			failed++
			t.Errorf("%s (line %d): %s\n  want %s\n  got  %s", c.name, c.line, c.fn, c.result, got)
		}
	}
	want := map[string]int{"can_fd_len": 21, "can_split": 59, "can_shape": 43, "can_rx": 119, "can_fc": 12, "can_fc_parse": 31,
		"can_id_fixed": 16, "can_id_pair": 13, "can_id_accept": 13, "can_max_packet": 6, "can_unit_size": 20, "can_fc_seq": 20, "can_id_explicit": 12}
	if fmt.Sprint(count) != fmt.Sprint(want) {
		t.Fatalf("the functions of the file: %v, expected %v", count, want)
	}
	t.Logf("can.linkvec: %d cases, %d function lines, %d passed, %d failed, 0 skipped", files, len(cases), len(cases)-failed, failed)
}
