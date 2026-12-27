package link_test

import (
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

func TestZeroConfigIsValid(t *testing.T) {
	if err := (link.Config{}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := link.NewConfig().Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRefusesByName(t *testing.T) {
	cases := map[string]link.Config{
		"stream window above 15": link.NewConfig(link.WithStreamWindow(16)),
		"stream window below -1": link.NewConfig(link.WithStreamWindow(-2)),
		"channels above 16":      link.NewConfig(link.WithChannels(17)),
		"max packet below 20":    link.NewConfig(link.WithMaxPacket(19)),
		"max message too big":    link.NewConfig(link.WithMaxMessage(70000)),
		"negative timeout":       link.NewConfig(link.WithTimeouts(-time.Second, 0, 0)),
		"duplicate codec":        link.NewConfig(link.WithCodecs(link.Raw, link.Raw)),
		"nil codec":              link.NewConfig(link.WithCodecs(nil)),
		"negative buffer":        {SubscribeBuffer: -1},
		"negative deadline":      {Deadline: -1},
	}
	for name, cfg := range cases {
		if err := cfg.Validate(); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("%s: got %v, want ErrInvalidArgument", name, err)
		}
	}
}

func TestNoStreamingAndWindowsAreValid(t *testing.T) {
	for _, w := range []int{link.NoStreaming, 1, 4, 15} {
		if err := link.NewConfig(link.WithStreamWindow(w)).Validate(); err != nil {
			t.Errorf("window %d: %v", w, err)
		}
	}
}
