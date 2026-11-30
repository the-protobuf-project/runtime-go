package memory

import (
	"context"
	"testing"
	"time"
)

// An expired key nobody reads again is still reclaimed, by the sweep that
// enough writes trigger.
func TestSweepReclaimsUntouchedKeys(t *testing.T) {
	ctx := context.Background()
	d := newDriver()
	if err := d.Set(ctx, "gone", []byte("x"), time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	for i := range sweepFloor {
		if err := d.Set(ctx, string(rune('a'+i%26))+string(rune(i)), nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	d.mu.Lock()
	_, held := d.keys["gone"]
	d.mu.Unlock()
	if held {
		t.Fatal("an expired key outlived a sweep")
	}
}
