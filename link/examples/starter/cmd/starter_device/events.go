package main

import (
	"errors"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// errTakenOver is the cause of the end of a run that another connection with the client identifier ended.
var errTakenOver = errors.New("taken over")

// onEvent says what the connection to the broker does. The first transport up is
// "listening": the device is subscribed to its to-device topic, so a host may start.
func onEvent(p *printer, listening *sync.Once, cancel func(error), e mqtt.Event) {
	switch e.Kind {
	case mqtt.EventUp:
		first := false
		listening.Do(func() { first = true })
		if first {
			p.say("listening")
		} else {
			p.say("connected to the broker again")
		}
	case mqtt.EventDown:
		p.say("the connection to the broker ended (reason code 0x%02X)", e.Code)
	case mqtt.EventRefused:
		p.say("the broker refused the connection (reason code 0x%02X): %v", e.Code, e.Err)
	case mqtt.EventTakenOver:
		p.say("another connection took over the client identifier (reason code 0x%02X)", e.Code)
		cancel(errTakenOver)
	}
}
