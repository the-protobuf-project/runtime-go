// Package mqtt is the Link transport over MQTT 5 (spec.md section 4.7, api.md
// section 7.3). It lives in its own folder so that a program that only talks
// over a serial line or UDP does not import an MQTT client.
//
// This file of the package describes the pure rules of the binding: the topic
// names, the parse of a received topic name, the unit size and the in-flight
// limit. They are checked by the function cases of pending/mqtt.linkvec.
package mqtt
