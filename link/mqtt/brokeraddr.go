package mqtt

import (
	"fmt"
	"net/url"

	"github.com/the-protobuf-project/runtime-go/link"
)

// brokerAddr is a broker URL read and checked.
type brokerAddr struct {
	hostport string
	tls      bool
	host     string
}

// brokerAddress reads the URL of a broker.
func brokerAddress(raw string) (brokerAddr, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return brokerAddr{}, fmt.Errorf("link/mqtt: broker address %q: %w", raw, link.ErrInvalidArgument)
	}
	a := brokerAddr{host: u.Hostname()}
	port := u.Port()
	switch u.Scheme {
	case "tcp", "mqtt":
		a.tls, port = false, orDefault(port, "1883")
	case "tls", "mqtts", "ssl":
		a.tls, port = true, orDefault(port, "8883")
	case "ws", "wss":
		return a, fmt.Errorf("link/mqtt: the scheme %s is not built: %w", u.Scheme, link.ErrUnsupported)
	default:
		return a, fmt.Errorf("link/mqtt: broker scheme %q: %w", u.Scheme, link.ErrInvalidArgument)
	}
	a.hostport = u.Hostname() + ":" + port
	return a, nil
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}
