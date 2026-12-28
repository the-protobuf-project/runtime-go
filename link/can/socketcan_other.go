//go:build !linux

package can

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
)

// openSocketCAN is not available off Linux: macOS has no AF_CAN and no virtual CAN interface (from memory).
func openSocketCAN(name string, _ options) (Port, error) {
	return nil, fmt.Errorf("link/can: SocketCAN %q needs Linux: %w", name, link.ErrUnsupported)
}
