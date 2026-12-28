package peer

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// rtProc is one real-time peer in a goroutine, with pipes for stdin and stdout.
type rtProc struct {
	in    *io.PipeWriter
	lines chan string
	exit  chan int
	seen  []string
}

func freePort(t *testing.T) int {
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Skip("no loopback:", err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

func startRT(t *testing.T, local, remote int) *rtProc {
	return startCfg(t, rtConfig{local: local, remote: remote})
}

// startCfg is startRT with the whole command line.
func startCfg(t *testing.T, cfg rtConfig) *rtProc {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	p := &rtProc{in: inW, lines: make(chan string, 1024), exit: make(chan int, 1)}
	go func() {
		p.exit <- runRealTime(context.Background(), cfg, inR, outW)
		outW.Close()
	}()
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	t.Cleanup(func() { inW.Close() })
	if l := p.next(t, "linkpeer 1"); l == "" {
		t.Fatal("no banner")
	}
	return p
}

func (p *rtProc) send(line string) { _, _ = io.WriteString(p.in, line+"\n") }

// next waits for a line that starts with prefix and returns it; other lines are kept in seen.
func (p *rtProc) next(t *testing.T, prefix string) string {
	t.Helper()
	for i, l := range p.seen {
		if strings.HasPrefix(l, prefix) {
			p.seen = append(p.seen[:i:i], p.seen[i+1:]...)
			return l
		}
	}
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				t.Fatalf("output ended waiting for %q (seen %q)", prefix, p.seen)
			}
			if strings.HasPrefix(l, prefix) {
				return l
			}
			p.seen = append(p.seen, l)
		case <-time.After(20 * time.Second):
			t.Fatalf("no %q within 20 s (seen %q)", prefix, p.seen)
		}
	}
}

func TestParseRealTime(t *testing.T) {
	good := [][]string{{"--udp", "4000", "4001"}, {"--udp", "1", "65535"}}
	for _, a := range good {
		if _, err := parseRealTime(a); err != nil {
			t.Errorf("%q: %v", a, err)
		}
	}
	for _, a := range []string{"--bad mild", "--udp 0 5", "--udp 5", "--udp 4000 4001 --bad mild", "--udp 4000 4001 --bad",
		"--udp 4000 4001 x", "--udp 70000 5", "--udp +5 6", "--udp 5 6 7 8", "--udp 5 x", "--udp --udp 5 6"} {
		if _, err := parseRealTime(strings.Fields(a)); err == nil {
			t.Errorf("%q parsed", a)
		}
	}
}

func TestRealTimeGrammar(t *testing.T) {
	a, b := freePort(t), freePort(t)
	p := startRT(t, a, b)
	for line, want := range map[string]string{
		"counters": errNotInitialised, "bogus": "err unknown command 'bogus'", "up 0": "err 'up' is a command of the lockstep profile",
		"publish 0 1 32 be 1 -": errNotInitialised, "init A 40 3 4 200 2 3 4 256 17": "err init failed: FLAGS must be 1 over UDP",
		"init A 23 1 4 200 2 3 4 256 17": "err init refused with -2", "\r": "err empty line",
	} {
		p.send(line)
		if got := p.next(t, "err"); got != want {
			t.Errorf("%q: got %q, want %q", line, got, want)
		}
	}
	p.send("init A 40 1 4 200 2 3 4 256 17")
	p.send("init A 40 1 4 200 2 3 4 256 17")
	p.next(t, errAlreadyInitialised)
	p.send("quit")
	p.next(t, "counters 0 1 ")
	p.next(t, "bye")
	if code := <-p.exit; code != 0 {
		t.Fatal("exit", code)
	}
}

func TestTwoRealTimePeers(t *testing.T) {
	pa, pb := freePort(t), freePort(t)
	a, b := startRT(t, pa, pb), startRT(t, pb, pa)
	a.send("init A 40 1 4 200 2 3 4 256 17")
	b.send("init B 40 1 4 200 2 3 4 256 17")
	a.send("publish 0 1 32 ack 7 0a0b")
	a.send("publish 0 1 33 be 8 -")
	a.send("call 0 2 40 5000 9 cafe")
	a.send("ping 0 10")
	a.send("publish 0 3 5000 be 11 00") // an id the table does not have: refused once the session is open
	for _, want := range []string{"done 7 0", "sent 8", "done 10 0", "refused 11 -7"} {
		a.next(t, want)
	}
	b.next(t, "message 1 32 1 0a0b")
	req := strings.Fields(b.next(t, "request "))
	b.send("reply 0 " + req[1] + " 0 beef")
	if got := a.next(t, "result 9 "); got != "result 9 0 beef" {
		t.Fatal(got)
	}
	a.send("call 0 2 40 60000 12 -")
	b.next(t, "request ")
	a.send("cancel 0 12")
	a.next(t, "result 12 1 -")
	b.next(t, "event CALL_CANCELLED")
	a.send("close 0")
	a.send("publish 0 1 32 ack 13 -")
	a.send("publish 0 1 32 be 14 -")
	a.send("call 0 1 32 100 15 -")
	for _, want := range []string{"done 13 14", "refused 14 -6", "result 15 14 -"} {
		a.next(t, want)
	}
	a.send("quit")
	b.send("quit")
	a.next(t, "bye")
	b.next(t, "bye")
}
