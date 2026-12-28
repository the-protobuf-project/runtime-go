package drivers

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// MQTTDevice returns the opener of the device end over a broker: the device id and the topic prefix are those of the
// binding (spec 4.7). The unit size is that of the binding; its driver does not give its transport, so its bytes are not counted.
func MQTTDevice(broker, id, prefix string, unit int) Opener {
	return func(ctx context.Context, cfg link.Config) (*End, error) {
		l, err := mqtt.Connect(ctx, cfg, mqtt.WithBroker(broker), mqtt.WithDeviceID(id), mqtt.WithPrefix(prefix), mqtt.WithUnitSize(unit))
		if err != nil {
			return nil, err
		}
		return &End{Link: l}, nil
	}
}

// MQTTHost returns the opener of the host end over a broker. Each session connects to the broker again and serves the device;
// closing the end closes that connection (the host of the binding keeps the port of a device until it is closed).
func MQTTHost(broker, id, prefix string, unit int) Opener {
	return func(ctx context.Context, cfg link.Config) (*End, error) {
		h, err := mqtt.Listen(ctx, cfg, mqtt.WithBroker(broker), mqtt.WithPrefix(prefix), mqtt.WithDevices(id), mqtt.WithUnitSize(unit))
		if err != nil {
			return nil, err
		}
		l, err := h.Open(id)
		if err != nil {
			_ = h.Close()
			return nil, err
		}
		return &End{Link: l, after: []func(){func() { _ = h.Close() }}}, nil
	}
}
