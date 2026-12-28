package can

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
)

func openUDP(string) (Port, error) {
	return nil, fmt.Errorf("link/can: udp frames: %w", link.ErrUnsupported)
}
