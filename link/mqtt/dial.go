package mqtt

import (
	"context"
	"crypto/tls"
	"net"
)

// dialBroker opens the transport connection to one broker: plain TCP, or TLS
// with the configuration the caller gave. MQTT is spoken on it by the client.
func dialBroker(ctx context.Context, a brokerAddr, o options) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	if !a.tls {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", a.hostport)
	}
	cfg := o.tls
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if cfg.ServerName == "" {
		cfg = cfg.Clone()
		cfg.ServerName = a.host
	}
	d := tls.Dialer{Config: cfg}
	return d.DialContext(ctx, "tcp", a.hostport)
}
