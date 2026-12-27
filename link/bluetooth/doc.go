// Package bluetooth is the Link transport over Bluetooth Low Energy, with this
// side as the central (spec.md section 4.6): it scans for the Link service, connects,
// discovers the two characteristics, subscribes, and writes one packet per write.
//
// The binding has no code of its own beyond the GATT profile: the BLE stack is
// CoreBluetooth on macOS and BlueZ over D-Bus on Linux. The stack library is the
// one dependency of this transport, so it lives in its own folder and, once it
// is chosen, in its own module with the same import path; a program that does
// not import this package never builds it. Use takes any [Client], so a program
// that already holds a connection, or a test, does not need the library.
//
//	l, err := bluetooth.Connect(ctx, "thermo-1", cfg)
package bluetooth
