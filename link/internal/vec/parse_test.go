package vec

import (
	"strings"
	"testing"
)

const head = "linkvec 1\n"

func TestParseErrorsNameFileAndLine(t *testing.T) {
	tests := []struct{ name, text, want string }{
		{"empty", "", "t.linkvec:1: empty file"},
		{"version", "linkvec 2\n", "t.linkvec:1: the first line is not 'linkvec 1'"},
		{"unknown top directive", head + "frob x\n", "t.linkvec:2: unknown directive \"frob\""},
		{"unknown step", head + "case a\n  ref x\n  zap 1\nend\n", "t.linkvec:4: unknown directive \"zap\""},
		{"unknown step in macro", head + "macro m\n  zap\nend\ncase a\nend\n", "t.linkvec:3: unknown directive \"zap\""},
		{"unknown link key", head + "case a\n  link frob=1\nend\n", "t.linkvec:2: unknown link key \"frob\""},
		{"unknown event", head + "case a\n  ignore event NOPE\nend\n", "t.linkvec:3: expected 'ignore event NAME'"},
		{"got unknown event", head + "case a\n  got event NOPE\nend\n", "t.linkvec:3: unknown event"},
		{"unknown counter", head + "case a\n  count NOPE=1\nend\n", "t.linkvec:3: unknown counter"},
		{"missing end", head + "case a\n  up 11223344\n", "t.linkvec:2: case a has no 'end'"},
		{"twice", head + "case a\nend\ncase a\nend\n", "t.linkvec:4: the name 'a' is used twice"},
		{"bad hex", head + "case a\n  rx 0g\nend\n", "t.linkvec:3: not a byte string"},
		{"lower case hex", head + "case a\n  rx ab\nend\n", "t.linkvec:3: not a byte string"},
		{"missing arrow", head + "case a\n  ping\nend\n", "t.linkvec:3: missing '-> RESULT'"},
		{"bad result", head + "case a\n  ping -> MAYBE\nend\n", "t.linkvec:3: not a RESULT"},
		{"unknown key of a step", head + "case a\n  close reason=1 why=2 -> OK\nend\n", "t.linkvec:3: unknown key why"},
		{"run of a missing macro", head + "case a\n  run nope\nend\n", "t.linkvec:3: expected 'run NAME'"},
		{"macro with link", head + "macro m\n  link mtu=20\nend\n", "t.linkvec:3: a macro holds steps only"},
		{"ref after steps", head + "case a\n  up 11223344\n  ref x\nend\n", "t.linkvec:4: 'ref' must come before"},
	}
	for _, tc := range tests {
		_, err := Parse("t.linkvec", []byte(tc.text))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want it to contain %q", tc.name, err, tc.want)
		}
	}
}

func TestParseMacroAndLink(t *testing.T) {
	text := head + `
macro up_a
  up 11223344
  state HELLO
end
case one
  ref the ref  # a comment
  link mtu=24 integrity=0
  link mtu=40 digests=00000000,09E263A3 names=1
  ignore event CAN_SEND
  run up_a
  count PACKETS_IN=0
end`
	cases, err := Parse("t.linkvec", []byte(text))
	if err != nil || len(cases) != 1 {
		t.Fatalf("%v %v", cases, err)
	}
	c := cases[0]
	if c.Ref != "the ref" || len(c.Steps) != 3 || c.Steps[0].Macro != "up_a" || c.Steps[0].RunLine != 12 {
		t.Errorf("case: %+v", c)
	}
	if c.Link.Facts.MTU != 40 || c.Link.Facts.Integrity || len(c.Link.Config.NamesDigests) != 2 || !c.Ignored["CAN_SEND"] {
		t.Errorf("link: %+v ignored %v", c.Link, c.Ignored)
	}
	if got := c.Steps[0].Where(); got != "line 4, inserted by run up_a at line 12" {
		t.Errorf("where: %s", got)
	}
}

func TestFunctionCases(t *testing.T) {
	text := head + `
case crc_ok
  crc prefix=- packet=313233343536373839 -> CBF43926
end
case crc_wrong
  crc prefix=- packet=313233343536373839 -> CBF43927
end
case enc
  cobs_encode 001100 -> 01021101
end
case dec_err
  cobs_decode 0311 -> ERROR
end
case dec_ok
  cobs_decode 0211 -> 11
end
case dec_wrong
  cobs_decode 0211 -> ERROR
end`
	cases, err := Parse("t.linkvec", []byte(text))
	if err != nil {
		t.Fatal(err)
	}
	wantFail := map[string]bool{"crc_wrong": true, "dec_wrong": true}
	for _, c := range cases {
		if err := Run(c); (err != nil) != wantFail[c.Name] {
			t.Errorf("%s: %v", c.Name, err)
		}
	}
}

func TestSecurityCaseIsSkipped(t *testing.T) {
	cases, err := Parse("t.linkvec", []byte(head+"case s\n  link security=required key_id=0 keys=0:"+strings.Repeat("00", 32)+"\n  ephemeral "+strings.Repeat("11", 32)+"\nend\n"))
	if err != nil {
		t.Fatal(err)
	}
	if reason, ok := IsSkip(Run(cases[0])); !ok || reason != SkipSecurity {
		t.Errorf("reason %q ok %v", reason, ok)
	}
}
