package clock

import (
	"testing"
	"time"
)

func TestTheClockIsFineAndKeepsPace(t *testing.T) {
	a, t0 := Now(), time.Now()
	step := time.Duration(0)
	for step == 0 {
		step = a.Since()
	}
	if step > 100*time.Microsecond {
		t.Errorf("the first step is %v", step)
	}
	time.Sleep(200 * time.Millisecond)
	if d := a.Since() - time.Since(t0); d < -50*time.Millisecond || d > 50*time.Millisecond {
		t.Errorf("%v apart from the clock of package time", d)
	}
}
