package isotp_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

const invalid = "INVALID_ARGUMENT"

// word is the result of a function that can refuse: its value, or the word of the file.
func word(err error, ok string) string {
	if errors.Is(err, core.ErrInvalidArgument) {
		return invalid
	}
	return ok
}

func split(t *testing.T, c fnCase) string {
	sp, err := isotp.NewSplit(c.args["frame"] == "fd", c.num(t, "txdl"), c.bytes(t, "unit"))
	if err != nil {
		return word(err, "")
	}
	var out []string
	for f, ok := sp.Next(); ok; f, ok = sp.Next() {
		out = append(out, up(f))
	}
	return strings.Join(out, " ")
}

func shape(t *testing.T, c fnCase) string {
	s, err := isotp.ShapeOf(c.args["frame"] == "fd", c.num(t, "txdl"), c.num(t, "len"))
	if err != nil {
		return word(err, "")
	}
	seq, lastf := "-", "-"
	if s.CFs > 0 {
		seq, lastf = strconv.Itoa(s.LastSeq), strconv.Itoa(s.LastF)
	}
	return fmt.Sprintf("first=%s f=%d n1=%d cfs=%d lastseq=%s lastf=%s", up(s.First), s.FirstF, s.FirstHeld, s.CFs, seq, lastf)
}

var kinds = map[isotp.FCKind]string{isotp.FCWait: "wait", isotp.FCOverflow: "ovflw", isotp.FCAbort: "abort", isotp.FCBad: "bad_frame"}

func fcParse(t *testing.T, c fnCase) string {
	k, bs, st := isotp.ParseFC(c.bytes(t, "frame"))
	if k == isotp.FCCTS {
		return fmt.Sprintf("cts bs=%d stmin=%d", bs, st)
	}
	return kinds[k]
}

// names lists the counters that went up, each as often as it went up.
func names(c isotp.Counters) string {
	var out []string
	for _, p := range []struct {
		n string
		v uint64
	}{{"CAN_BAD_FRAME", c.BadFrame}, {"CAN_UNEXPECTED", c.Unexpected}, {"CAN_SEQ", c.Seq}, {"CAN_RX_FULL", c.RxFull}, {"CAN_FC_ABORT", c.FCAbort}} {
		for i := uint64(0); i < p.v; i++ {
			out = append(out, p.n)
		}
	}
	if len(out) == 0 {
		return "-"
	}
	return strings.Join(out, ",")
}

func rx(t *testing.T, c fnCase) string {
	var ctr isotp.Counters
	r, err := isotp.NewReceiver(c.num(t, "max_packet"), c.num(t, "bs"), c.num(t, "stmin"), &ctr)
	if err != nil {
		t.Fatalf("line %d: %v", c.line, err)
	}
	var items []string
	for _, f := range strings.Split(c.args["frames"], ",") {
		out := r.Frame(0, unhex(t, f), c.args["room"] != "0")
		if out.HasFC {
			items = append(items, "fc:"+up(out.FC[:]))
		}
		if out.Unit != nil {
			items = append(items, "unit:"+up(out.Unit))
		}
	}
	return strings.Join(append(items, "ctr="+names(ctr)), " ")
}

func fcSeq(t *testing.T, c fnCase) string {
	var ctr isotp.Counters
	var items []string
	waits, waiting := 0, true
	for _, f := range strings.Split(c.args["frames"], ",") {
		k, bs, st := isotp.FCStep(&waits, unhex(t, f), &ctr)
		waiting = k == isotp.FCWait || k == isotp.FCBad
		if k == isotp.FCCTS {
			items = append(items, fmt.Sprintf("cts:%d:%d", bs, st))
		}
		if k == isotp.FCAbort {
			items = append(items, "abort")
			waiting = false
			break
		}
	}
	if waiting {
		items = append(items, "waiting")
	}
	return strings.Join(append(items, "ctr="+names(ctr)), " ")
}
