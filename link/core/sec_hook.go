package core

import "github.com/the-protobuf-project/runtime-go/link/internal/sechook"

func init() {
	sechook.SetSendCounter = func(v any, counter uint32) bool {
		c, ok := v.(*Core)
		if !ok || !c.sec.keyed {
			return false
		}
		c.sec.sendCtr = counter
		return true
	}
}
