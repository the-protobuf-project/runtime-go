# MQTT

The Link transport over MQTT 5 through a broker. The topics are `PREFIX/ID/from-device` and `PREFIX/ID/to-device`, and the device ID is 1 to 64 bytes of `A-Z a-z 0-9 . _ -`. The package is the only one that imports an MQTT client (paho.golang). What the transport does is in [the specification](https://github.com/the-protobuf-project/link/blob/main/docs/spec.md), section 4.7.

## Run the starter over a test broker

The broker is for tests: loopback, no authentication, no TLS. Run from `link`, the folder above this one.

```sh
(cd mqtt/internal/broker && go build -o /tmp/broker .)
(cd examples && go build -o /tmp/starter_host ./starter/cmd/starter_host \
             && go build -o /tmp/starter_device ./starter/cmd/starter_device)

/tmp/broker -addr 127.0.0.1:18830 &
/tmp/starter_device -mqtt tcp://127.0.0.1:18830 -prefix tpp/link -device thermo-001 -seconds 30 &
/tmp/starter_host   -mqtt tcp://127.0.0.1:18830 -prefix tpp/link -device thermo-001
```

```text
host: starter_host (Go, runtime-go), MQTT tcp://127.0.0.1:18830, prefix tpp/link, device thermo-001
host: table: 3 names, names digest 0xf96d1da9, schema digest 0x2dd3c53d
host: session open: names agreed 3, schemas equal true
host: PublishReading: 3 readings, 1001 to 1003 in order
...
host: all 8 phases passed
```

The host exited with 0.

```go
dev, err := mqtt.Connect(ctx, cfg, mqtt.WithBroker("tcp://127.0.0.1:18830"), mqtt.WithDeviceID("dev-001"))

host, err := mqtt.Listen(ctx, cfg, mqtt.WithBroker("tcp://127.0.0.1:18830"), mqtt.WithDevices("dev-001"))
l, err := host.Open("dev-001")        // or: l, id, err := host.Accept(ctx)
```

`mqtt.Connect` returns at once and keeps trying; with no broker it returns nil and `WaitOpen` ends with `context deadline exceeded`. `WithDialer` takes your own connection (TLS, WebSocket, proxy); there is no TLS or WebSocket test. `mqtt.Connect` has no `Use` of a connected client.

## Troubleshooting

| You see | Why | Fix |
| --- | --- | --- |
| `link/mqtt: device_id "bad id": link: invalid argument` | A device ID with a character outside the set above, or longer than 64 | Use a valid ID |
| `context deadline exceeded` from `WaitOpen` | No broker at the URL; `Connect` itself returned nil | Start the broker, check the URL |
