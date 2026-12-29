# updates

**Send firmware to a device over a [link](../link), and know how it went.**

```sh
go get github.com/the-protobuf-project/runtime-go/updates
```

A device takes an image only with a signature that it trusts. It restarts into the new image on trial, and keeps it when it is
confirmed; otherwise the old image runs again.

## Send a release

```go
host, err := updates.Connect(ctx, func(ctx context.Context, cfg link.Config) (link.Link, error) {
	return udp.Connect(ctx, "192.0.2.7:4000", cfg)
}, updates.WithRecorder(store))
if err != nil {
	return err
}
defer host.Close()

release, err := updates.NewRelease(signed, file, size)
if err != nil {
	return err
}
attempt, err := host.Run(ctx, release, updates.NewAttemptID(), updates.RunOptions{})
```

`attempt.Outcome` says how it ended: confirmed, rolled back, refused, stalled and so on, with a reason. `store` gets the record at
each change.

> [!TIP]
> Keep the attempt id. After a lost connection or a restart of your program, call `Run` with the same id: it goes on from the byte
> that the device holds.

If the link already exists, `updates.Use(l)` borrows it. If your own service shares that link, give its ids with
`updates.WithTable`.

## Sign a release

```go
size, digest, err := updates.Digest(file)
signed, err := updates.Sign(updates.Manifest{
	ImageSize: size, ImageDigest: digest,
	Version:  updates.Version{Major: 1, Minor: 4},
	Product:  product, // the 16 bytes that the device has too
	Hardware: 1 << 3,  // hardware revision 3
}, keyID, key)
```

`key` is a `crypto.Signer` with an Ed25519 key, so it can stay in a key service.

> [!WARNING]
> Whoever has the private key can put any program on your devices. Keep it where releases are made, and not on the machine that
> sends them. The signing scheme has not had an outside review yet.

## Update a part of the devices first

[`rollout`](rollout) decides who is offered a release: a test group, then a growing share, with a pause and a stop when too many
fail.

```go
d := rollout.Decide(rollout.Input{Device: dev, Release: rel, Policy: policy, Fleet: counts, Now: time.Now().Unix()})
if d.Offer {
	// host.Run(...)
}
```

It keeps nothing: your program holds the devices, the groups and the counts.

## From the command line

```sh
go run ./cmd/updates_host --port 4001 --device 192.0.2.7:4000 --image app.bin --manifest app.manifest
```

## What has been tested

| Tested | With |
| --- | --- |
| Whole updates, cuts, a bad link, refusals, rollbacks | a device in Go, in memory |
| Resume after the host or the device was killed, trial, revert | the C device of [runtime-cpp](https://github.com/the-protobuf-project/runtime-cpp/tree/main/updates), over UDP on one computer |
| Manifests and rollout decisions | the shared test vectors |

It has not updated a real board yet.
