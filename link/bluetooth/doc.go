// Package bluetooth is the Link transport over Bluetooth Low Energy, with this
// side as the central (spec.md section 4.6): it subscribes to one characteristic,
// writes one packet per write to the other, and reports the unit size of the connection.
//
// The package has no Bluetooth stack of its own. The program brings one as a [Client], a
// small interface over a connection whose Link service is discovered, and either lends it:
//
//	l, err := bluetooth.Use(client, cfg)
//
// or gives Connect a function that scans and connects, and Link then owns the connection:
//
//	l, err := bluetooth.Connect(ctx, "thermo-1", cfg, bluetooth.WithDialer(dial))
//
// It is tested with a client in memory. It has not run on a radio.
package bluetooth
