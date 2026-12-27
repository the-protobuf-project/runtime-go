package mqtt_test

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/vec"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

const pendingDir = "../testdata/vectors/pending"

// fnCase is one function case of mqtt.linkvec: the line "mqtt_x k=v ... -> RESULT".
type fnCase struct {
	name, fn, result string
	args             map[string]string
	line             int
}

// readCases reads the cases of the file; a case holds one function line.
func readCases(t *testing.T) []fnCase {
	t.Helper()
	data, err := os.ReadFile(pendingDir + "/mqtt.linkvec")
	if err != nil {
		t.Fatal(err)
	}
	var out []fnCase
	var name string
	for i, raw := range strings.Split(string(data), "\n") {
		f := strings.Fields(raw)
		switch {
		case len(f) == 2 && f[0] == "case":
			name = f[1]
		case len(f) > 0 && strings.HasPrefix(f[0], "mqtt_"):
			c := fnCase{name: name, fn: f[0], args: map[string]string{}, line: i + 1}
			for j, w := range f[1:] {
				if w == "->" {
					c.result = f[j+2]
					break
				}
				k, v, _ := strings.Cut(w, "=")
				c.args[k] = v
			}
			out = append(out, c)
		}
	}
	return out
}

// text decodes a byte string of the file: hex, or "-" for none.
func (c fnCase) text(t *testing.T, key string) string {
	t.Helper()
	if c.args[key] == "-" {
		return ""
	}
	b, err := hex.DecodeString(c.args[key])
	if err != nil {
		t.Fatalf("line %d: %s=%q: %v", c.line, key, c.args[key], err)
	}
	return string(b)
}

// num reads a number of the file; "-" is absent.
func (c fnCase) num(t *testing.T, key string) int {
	t.Helper()
	if c.args[key] == "-" {
		return mqtt.Absent
	}
	n, err := strconv.Atoi(c.args[key])
	if err != nil {
		t.Fatalf("line %d: %s=%q: %v", c.line, key, c.args[key], err)
	}
	return n
}

func (c fnCase) direction() mqtt.Direction {
	if c.args["dir"] == "to-device" {
		return mqtt.ToDevice
	}
	return mqtt.FromDevice
}

// run calls the function of the case and returns its result in the words of the file.
func (c fnCase) run(t *testing.T) string {
	switch c.fn {
	case "mqtt_topic":
		s, err := mqtt.TopicName(c.text(t, "prefix"), c.text(t, "device"), c.direction())
		if err != nil {
			return "ERROR"
		}
		return strings.ToUpper(hex.EncodeToString([]byte(s)))
	case "mqtt_parse_topic":
		s, err := mqtt.ParseTopic(c.text(t, "prefix"), c.text(t, "topic"), c.direction())
		if err != nil {
			return "ERROR"
		}
		return strings.ToUpper(hex.EncodeToString([]byte(s)))
	case "mqtt_unit_size":
		u, err := mqtt.UnitSize(c.num(t, "c"), c.num(t, "p"), c.num(t, "topic"), c.num(t, "props"))
		switch {
		case errors.Is(err, link.ErrInvalidArgument):
			return "INVALID_ARGUMENT"
		case errors.Is(err, mqtt.ErrUnitTooSmall):
			return "DOWN"
		}
		return strconv.Itoa(u)
	case "mqtt_inflight":
		n, err := mqtt.InflightLimit(c.num(t, "rm"))
		if errors.Is(err, mqtt.ErrReceiveMaximumZero) {
			return "PROTOCOL_ERROR"
		}
		return strconv.Itoa(n)
	}
	return "unknown function " + c.fn
}

// TestFunctionVectors runs the 117 function cases of pending/mqtt.linkvec and
// prints the total line.
func TestFunctionVectors(t *testing.T) {
	if err := vec.VerifySums(pendingDir); err != nil {
		t.Fatal(err)
	}
	cases := readCases(t)
	count, failed := map[string]int{}, 0
	for _, c := range cases {
		count[c.fn]++
		if got := c.run(t); got != c.result {
			failed++
			t.Errorf("%s (line %d): %s expected %s, got %s", c.name, c.line, c.fn, c.result, got)
		}
	}
	want := map[string]int{"mqtt_topic": 35, "mqtt_parse_topic": 31, "mqtt_unit_size": 43, "mqtt_inflight": 8}
	if fmt.Sprint(count) != fmt.Sprint(want) {
		t.Fatalf("the functions of the file: %v, expected %v", count, want)
	}
	t.Logf("mqtt.linkvec: %d cases, %d passed, %d failed (topic %d, parse %d, unit size %d, in-flight %d)",
		len(cases), len(cases)-failed, failed, count["mqtt_topic"], count["mqtt_parse_topic"], count["mqtt_unit_size"], count["mqtt_inflight"])
}
