// Command updates_host sends a signed release to a device over UDP and says how it went.
//
//	updates_host --port 4001 --device 192.0.2.7:4000 --image app.bin --manifest app.manifest
//
// The manifest file is what [updates.Signed.MarshalBinary] writes. The arguments, the lines
// and the exit codes are those of updates_host of runtime-cpp: 0 confirmed, 20 rolled back,
// 21 failed, 22 cancelled, 23 stalled, 24 unreachable, 25 refused, 26 lost, 27 another attempt
// is active, 28 ready and not applied, 29 left on trial, 30 no updates service on the device;
// 2 for wrong arguments, 4 for a port that is taken and 1 for anything else.
package main
