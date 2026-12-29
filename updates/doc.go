// Package updates sends firmware to a device over a link and keeps the record of
// how it went: the updater's side of the service tpp.updates.v1.Updates.
//
// A release is an image and a signed manifest. The device checks the signature,
// takes the image in chunks, restarts into it on trial, and keeps it only when
// it is confirmed; otherwise the old image runs again.
//
//	l, err := udp.Connect(ctx, "192.0.2.7:4000", updates.Config(link.NewConfig()))
//	if err != nil { return err }
//	host, err := updates.Use(l, updates.WithRecorder(store))
//	if err != nil { return err }
//	defer host.Close()
//
//	release, err := updates.NewRelease(signed, file, size)
//	if err != nil { return err }
//	attempt, err := host.Run(ctx, release, attemptID, updates.RunOptions{})
//	if err != nil { return err }
//	fmt.Println(attempt.Outcome) // confirmed
//
// # What a run survives
//
// Run asks the device where it is before every step, and does the one step that
// follows. A lost reply, a cut connection, a restart of the device and a restart
// of this program all lead to the same end: call Run again with the same attempt
// id, and it goes on from the offset that the device holds.
//
// An attempt id is a number other than 0 that the program picks for each
// decision to update a device. The same id again is the same attempt; a new id
// is a new one. [NewAttemptID] draws one.
//
// # Who may update
//
// The device trusts a public key, not this program and not the connection. Keep
// the private key where releases are made: [Sign] takes a crypto.Signer, so the
// key can stay in a key service. The signature is Ed25519.
//
// Package rollout decides which devices are offered a release, and when.
package updates
