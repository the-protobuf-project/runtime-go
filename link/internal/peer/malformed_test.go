package peer

import (
	"strings"
	"testing"
)

var badLines = []string{
	"", "bogus", "UP 1", "up", "up 1 2", "up x", "up -1", "up +1", "up 1.5", "up 99999999999999999999",
	"up 9223372036854775808", " up 1", "up  1", "up 1 ", "init A 40 1 4 200 2 3 4 256",
	"init C 40 1 4 200 2 3 4 256 17", "init A 40 1 4 200 2 3 4 256 -1",
	"init A 40 1 4 200 2 3 4 4294967296 17", "init A 40 0 4 200 2 3 4 256 17", "init A 40 16 4 200 2 3 4 256 17",
	"set_mtu 1", "set_mtu 1 x", "rx 1", "rx 1 zz", "rx 1 abc", "rx 1 a", "rx 1 --", "publish 1 1 32 ack 1",
	"publish 1 1 32 maybe 1 00", "publish 1 1 32 ACK 1 00", "call 1 1 32 100 1", "call 1 1 32 -5 1 00", "cancel 1",
	"reply 1 1 0", "reply 1 1 -1 00", "ping 1", "deadline 1", "counters now", "quit now",
	"item 1 5 zz", "end 1", "ritem 1 2", "consume 1 both 5 1", "consume 1 caller 5",
}

func TestErrIsTheWholeAnswer(t *testing.T) {
	p := newTestPeer(t)
	equal(t, p.send(initLine), ok(0), "init")
	for _, line := range badLines {
		isErr(t, p.send(line), line)
		equal(t, p.send("poll 5"), []string{"none", "rc 0", "ok"}, line)
	}
}

func TestReasons(t *testing.T) {
	p := newTestPeer(t)
	equal(t, p.send("rx 1 zz"), []string{"err bad hex 'zz'"}, "hex")
	equal(t, p.send("bogus"), []string{"err unknown command 'bogus'"}, "unknown")
	equal(t, p.send("b\xf6gus"), []string{"err unknown command 'b?gus'"}, "ascii")
	equal(t, p.send("\r"), []string{"err empty line"}, "empty")
}

func TestBeforeInit(t *testing.T) {
	p := newTestPeer(t)
	for _, line := range strings.Fields("up down close restart tick poll deadline counters") {
		cmd := line
		if line != "deadline" && line != "counters" {
			cmd += " 1"
		}
		isErr(t, p.send(cmd), cmd)
	}
	equal(t, p.send("quit"), ok(0), "quit")
	var out strings.Builder
	newLockstep(&out).serve(strings.NewReader("poll 1\nquit\n"))
	if out.String() != "linkpeer 1\nerr no link: send init first\nrc 0\nok\n" {
		t.Fatalf("%q", out.String())
	}
}

func TestRefusedInit(t *testing.T) {
	p := newTestPeer(t)
	equal(t, p.send("init A 23 1 4 200 2 3 4 256 17"), ok(-2), "unit 23")
	equal(t, p.send("init A 40 1 99 200 2 3 4 256 17"), ok(-2), "channels")
	isErr(t, p.send("poll 1"), "still no link")
	equal(t, p.send(initLine+" 16"), ok(-2), "window 16")
	equal(t, p.send(initLine+" 15"), ok(0), "window 15")
	// A refused init changes nothing: the link, its tags and the nonce count stay.
	equal(t, p.send("init A 23 1 4 200 2 3 4 256 17"), ok(-2), "refused again")
	equal(t, p.send("poll 1"), []string{"none", "rc 0", "ok"}, "link stays")
}

func TestLineRules(t *testing.T) {
	for _, flags := range []int{1, 3, 5, 9, 11, 13} {
		c := initParams{unit: 40, flags: uint32(flags)}
		if c.config().MaxPacket != 36 {
			t.Errorf("FLAGS %d: max_packet %d", flags, c.config().MaxPacket)
		}
	}
	for _, flags := range []int{7, 15} {
		if (initParams{unit: 40, flags: uint32(flags)}).config().MaxPacket != 40 {
			t.Errorf("FLAGS %d", flags)
		}
	}
	equal(t, newTestPeer(t).send("init A 20 7 4 200 2 3 4 256 17"), ok(0), "unit 20 flags 7")
	for _, flags := range []string{"1", "3", "5"} {
		equal(t, newTestPeer(t).send("init A 20 "+flags+" 4 200 2 3 4 256 17"), ok(-2), "unit 20 flags "+flags)
	}
}

func TestBigNumbersAreErr(t *testing.T) {
	big := "4294967296"
	p := newTestPeer(t)
	equal(t, p.send(initLine), ok(0), "init")
	for _, line := range []string{
		"set_mtu 1 " + big, "publish 1 " + big + " 32 ack 1 00", "publish 1 1 " + big + " ack 1 00",
		"publish 1 1 32 ack " + big + " 00", "call 1 1 32 " + big + " 1 00", "call 1 1 32 100 " + big + " 00",
		"cancel 1 " + big, "reply 1 " + big + " 0 00", "reply 1 1 " + big + " 00", "ping 1 " + big,
		"init A " + big + " 1 4 200 2 3 4 256 17", "init A 40 1 4 200 2 3 4 " + big + " 17",
		"init A 40 1 4 200 2 3 4 256 18446744073709551616", "up 9223372036854775808", "item 1 " + big + " 00",
		"consume 1 caller 1 " + big,
	} {
		isErr(t, p.send(line), line)
	}
	equal(t, p.send("up 9223372036854775807"), ok(0), "largest T")
}

func TestRefusedValuesKeepTheirRc(t *testing.T) {
	p := newTestPeer(t)
	equal(t, p.send(initLine), ok(0), "init")
	for _, line := range []string{"set_mtu 1 4294967295", "set_mtu 1 2147483648", "set_mtu 1 000000000000000000000065536"} {
		equal(t, p.send(line), ok(-2), line)
	}
	for _, line := range []string{"publish 2 4294967295 32 ack 1 00", "publish 2 1 4294967295 be 1 00", "call 2 1 32 4294967295 1 00"} {
		got := p.send(line)
		if len(got) != 2 || got[1] != "ok" || !strings.HasPrefix(got[0], "rc -") {
			t.Errorf("%s: %q", line, got)
		}
	}
	equal(t, newTestPeer(t).send("init A 40 1 4 200 2 3 4 256 18446744073709551615"), ok(0), "seed")
	equal(t, newTestPeer(t).send("init A 4294967295 1 4 200 2 3 4 256 17"), ok(-2), "unit")
}

func TestCarriageReturnThroughServe(t *testing.T) {
	var out strings.Builder
	newLockstep(&out).serve(strings.NewReader("init A 40 1 4 200 2 3 4 256 17\r\ntick 5\r\r\nti\rck 6\ntick 7\r\nquit"))
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 9 || lines[0] != "linkpeer 1" || !strings.HasPrefix(lines[3], "err ") || !strings.HasPrefix(lines[4], "err ") {
		t.Fatalf("%q", lines)
	}
}
