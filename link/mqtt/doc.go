// Package mqtt is the Link transport over MQTT 5 through a broker (spec.md
// section 4.7, api.md section 7.3): one PUBLISH for each unit, QoS 1, a device
// topic pair prefix/device_id/from-device and prefix/device_id/to-device.
//
// It is the one package of Link that imports an MQTT client (paho.golang), so a
// program that talks over a serial line or UDP does not link one. The client is
// used without autopaho: each connection has a paho client of its own with a
// session state of its own, so no PUBLISH can wait in an outbox or an offline
// queue and be sent after a reconnect (autopaho queues for a later connection by
// default, and its session outlives the connection).
//
//	d, err := mqtt.Connect(ctx, cfg, mqtt.WithBroker("tcp://broker:1883"), mqtt.WithDeviceID("dev-001"))
//
//	host, _ := mqtt.Listen(ctx, cfg, mqtt.WithBroker("tcp://broker:1883"))
//	for { l, id, err := host.Accept(ctx); go serve(l, id) }
//
// # Facts
//
// The binding states boundaries, integrity and ordered, and not reliable: the
// broker can take a unit and discard it. Link adds progress ACKs, the fragment
// window and the shorter ack timeout; set the ack timeout of the link above the
// time of four legs. A caller that requires Reliable is refused by name.
//
// # What the binding fixes
//
// Clean Start 1 and no Session Expiry Interval, QoS 1 everywhere, no retained
// message (Retain Handling 2 in every subscription), No Local, no will, no
// property in a PUBLISH, Topic Alias Maximum 0, a Receive Maximum from the
// hand-over (at most 64), no shared subscription. A received PUBLISH is
// acknowledged after the unit was given to the link. At most N PUBLISH packets
// are unacknowledged (the smaller of 64, the Receive Maximum of the broker and
// [WithInflight]). The unit size U is computed for each connection from the
// Maximum Packet Size of the CONNACK ([UnitSize]); the transport is reported up
// only after a successful CONNACK, a Receive Maximum other than 0, QoS 1,
// every SUBACK with 0x01, and U of at least 20.
//
// # Down and up
//
// When the connection ends the link is told Down, every unsent or unacknowledged
// PUBLISH is dropped and nothing of that session is sent on the next connection.
// The binding reconnects after [WithReconnect] (1 s doubling to 60 s), except
// after reason code 0x8E (session taken over): it then tells the application
// ([EventTakenOver]) and stays down. A PUBACK of 0x80 or more is reported
// ([EventPubackRejected]) and counted ([Stats]); it is not a down.
//
// # Refused attempts
//
// An attempt that fails before transport up is told as [EventRefused] with a
// reason code. A Receive Maximum of 0 in the CONNACK: DISCONNECT 0x82, code 0x82.
// A host with no list of devices and a CONNACK without the wildcard: no SUBSCRIBE,
// DISCONNECT 0x00, code 0xA2. A unit size below 20 (the Maximum Packet Size of the
// broker leaves no room): DISCONNECT 0x00, code 0x95. A refused subscription: the
// code of the SUBACK. A PUBLISH with no payload is delivered to Link as a unit of
// zero length (Link drops it as EMPTY_FRAME), acknowledged, and never ends the connection.
//
// # Host
//
// A host has one connection and one link for each device_id. It subscribes to the
// wildcard, or to one topic for each device of [WithDevices]. A link is started
// when a unit of a device arrives, at most [WithMaxLinks] of them, and [Host.Accept]
// gives it out; [Host.Open] starts the link of a device that the application names.
// Units of one device reach its link in the order in which they arrived.
//
// # Your own connection: WithDialer
//
// [WithDialer] takes a [Dialer], a function that returns a fresh net.Conn for each
// attempt, instead of a broker address: TLS with certificates of the application,
// a WebSocket stream, a proxy or a tunnel become the application's business, and
// the binding still writes the CONNECT, subscribes, checks CONNACK and SUBACK,
// keeps the state of the connection, reconnects and closes what it was given.
// The Dialer must return a new connection that is an ordered, intact byte stream
// and that does not redial or replay by itself.
//
// # Use is not offered
//
// The other transports have a Use that borrows what the application made. Here a
// Use that takes a connected paho client is not built, because spec.md 4.7 could
// not be kept true with it: a paho client does not show the CONNECT it sent (Clean
// Start, Session Expiry Interval, Receive Maximum), its session store and outbox
// (a PUBLISH must never outlive its connection), whether it acknowledges by hand
// or the reason code of a DISCONNECT (0x8E must stop the reconnection), and it
// cannot reconnect, so the binding could neither check nor repair what it must.
// The application would have to promise all of it, and the binding would report
// a transport up that it could not vouch for. The Dialer leaves the CONNECT to
// the binding and asks the application for a connection only.
//
// Not built: the schemes ws and wss in [WithBroker] (a Dialer can carry a
// WebSocket), a Use of a connected client, Topic Alias.
package mqtt
