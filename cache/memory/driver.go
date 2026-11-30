package memory

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/cache/core"
)

// sweepFloor is the fewest writes between two sweeps, so a small map is not
// walked on every other write.
const sweepFloor = 1024

// entry is one key: a value or a set, and when it expires (zero: never).
type entry struct {
	value   []byte
	members map[string]struct{}
	expires time.Time
}

func (e entry) live(now time.Time) bool { return e.expires.IsZero() || now.Before(e.expires) }

// driver is every core capability over one map. One mutex guards it: each
// call is a map operation, far shorter than the round trip a network driver
// spends, so there is no pool to keep.
type driver struct {
	mu     sync.Mutex
	keys   map[string]entry
	writes int // since the last sweep
}

var (
	_ core.Driver  = (*driver)(nil)
	_ core.Sets    = (*driver)(nil)
	_ core.Leases  = (*driver)(nil)
	_ core.Scanner = (*driver)(nil)
	_ core.Bulk    = (*driver)(nil)
	_ core.Fenced  = (*driver)(nil)
)

func newDriver() *driver { return &driver{keys: map[string]entry{}} }

func expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return time.Now().Add(ttl)
}

// get is key's live entry, dropping it if it has expired. d.mu is held.
func (d *driver) get(key string) (entry, bool) {
	e, ok := d.keys[key]
	if ok && !e.live(time.Now()) {
		delete(d.keys, key)
		return entry{}, false
	}
	return e, ok
}

// put stores e under key, and sweeps once writes since the last sweep number
// as many as the keys held: each sweep is paid for by as many writes as it
// walks. d.mu is held.
func (d *driver) put(key string, e entry) {
	d.keys[key] = e
	d.writes++
	if d.writes < max(sweepFloor, len(d.keys)) {
		return
	}
	d.writes = 0
	now := time.Now()
	for k, e := range d.keys {
		if !e.live(now) {
			delete(d.keys, k)
		}
	}
}

func (d *driver) Name() string { return Backend }

func (d *driver) Get(_ context.Context, key string) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.get(key)
	if !ok || e.members != nil {
		return nil, core.ErrMiss
	}
	return bytes.Clone(e.value), nil
}

func (d *driver) Set(_ context.Context, key string, value []byte, ttl time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.put(key, entry{value: bytes.Clone(value), expires: expiry(ttl)})
	return nil
}

func (d *driver) Add(_ context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.get(key); ok {
		return false, nil
	}
	d.put(key, entry{value: bytes.Clone(value), expires: expiry(ttl)})
	return true, nil
}

func (d *driver) Replace(_ context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.get(key); !ok {
		return false, nil
	}
	d.put(key, entry{value: bytes.Clone(value), expires: expiry(ttl)})
	return true, nil
}

func (d *driver) Delete(_ context.Context, keys ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, k := range keys {
		delete(d.keys, k)
	}
	return nil
}

func (d *driver) Exists(_ context.Context, key string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.get(key)
	return ok, nil
}

func (d *driver) Touch(_ context.Context, key string, ttl time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.get(key)
	if !ok {
		return core.ErrMiss
	}
	e.expires = expiry(ttl)
	d.keys[key] = e
	return nil
}

// TTL is how long key has left, zero when it has no expiry.
func (d *driver) TTL(_ context.Context, key string) (time.Duration, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.get(key)
	switch {
	case !ok:
		return 0, core.ErrMiss
	case e.expires.IsZero():
		return 0, nil
	default:
		return time.Until(e.expires), nil
	}
}
