package peer

import (
	"errors"
	"fmt"
	"strconv"
)

// rtConfig is the command line of the real-time profile (interop.md section 6.1).
type rtConfig struct {
	local, remote int
	can           bool // --can-udp: the units cross as CAN frames, one in each datagram (interop.md is silent: docs/design-can.md)
	fd            bool // --fd with --can-udp: CAN FD frames with the bit rate switch
}

func port(word string) (int, error) {
	n, err := strconv.Atoi(word)
	if err != nil || len(word) > 5 || word[0] == '+' || word[0] == '-' || n < 1 || n > 65535 {
		return 0, fmt.Errorf("bad port '%s'", shown(word))
	}
	return n, nil
}

// parseRealTime reads "--udp LOCAL_PORT PEER_PORT [--bad PROFILE]" or "--can-udp LOCAL_PORT PEER_PORT [--fd]". Any
// other command line is an error (exit code 2), and so is --bad: this peer has no bad
// link of its own, so the orchestrator is run with --profile none.
func parseRealTime(args []string) (rtConfig, error) {
	if len(args) >= 3 && args[0] == "--can-udp" {
		cfg := rtConfig{can: true}
		var err error
		if cfg.local, err = port(args[1]); err != nil {
			return rtConfig{}, err
		}
		if cfg.remote, err = port(args[2]); err != nil {
			return rtConfig{}, err
		}
		switch rest := args[3:]; {
		case len(rest) == 0:
			return cfg, nil
		case len(rest) == 1 && rest[0] == "--fd":
			cfg.fd = true
			return cfg, nil
		}
		return rtConfig{}, errors.New("too many or unknown words")
	}
	if len(args) < 3 || args[0] != "--udp" {
		return rtConfig{}, errors.New("expected --udp LOCAL_PORT PEER_PORT or --can-udp LOCAL_PORT PEER_PORT [--fd]")
	}
	local, err := port(args[1])
	if err != nil {
		return rtConfig{}, err
	}
	remote, err := port(args[2])
	if err != nil {
		return rtConfig{}, err
	}
	switch rest := args[3:]; {
	case len(rest) == 0:
		return rtConfig{local: local, remote: remote}, nil
	case len(rest) == 2 && rest[0] == "--bad":
		return rtConfig{}, errors.New("--bad is not implemented: run the orchestrator with --profile none")
	}
	return rtConfig{}, errors.New("too many or unknown words")
}
