package peer

import (
	"context"
	"errors"
	"io"
)

// rtConfig is the command line of the real-time profile.
type rtConfig struct {
	local, remote int
	bad           string
}

func parseRealTime(args []string) (rtConfig, error) {
	return rtConfig{}, errors.New("real time: not available yet")
}

func runRealTime(ctx context.Context, cfg rtConfig, in io.Reader, out io.Writer) int { return 2 }
