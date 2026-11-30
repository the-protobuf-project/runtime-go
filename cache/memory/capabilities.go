package memory

import (
	"bytes"
	"context"
)

// The optional capabilities, kept apart from the required ones.

func (d *driver) SetAdd(_ context.Context, key string, members ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, _ := d.get(key)
	if e.members == nil {
		// A set replaces a value under the same key, keeping its lease.
		e = entry{members: map[string]struct{}{}, expires: e.expires}
	}
	for _, m := range members {
		e.members[m] = struct{}{}
	}
	d.put(key, e)
	return nil
}

func (d *driver) SetRemove(_ context.Context, key string, members ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.get(key)
	if !ok || e.members == nil {
		return nil
	}
	for _, m := range members {
		delete(e.members, m)
	}
	if len(e.members) == 0 {
		delete(d.keys, key) // as Redis drops an emptied set
	}
	return nil
}

func (d *driver) SetMembers(_ context.Context, key string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, _ := d.get(key)
	out := make([]string, 0, len(e.members))
	for m := range e.members {
		out = append(out, m)
	}
	return out, nil
}

// Scan lists the live keys matching a glob, as SCAN MATCH does.
func (d *driver) Scan(_ context.Context, pattern string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for k := range d.keys {
		if _, ok := d.get(k); ok && match(pattern, k) {
			out = append(out, k)
		}
	}
	return out, nil
}

func (d *driver) GetMany(_ context.Context, keys []string) ([][]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([][]byte, len(keys))
	for i, k := range keys {
		if e, ok := d.get(k); ok && e.members == nil {
			out[i] = bytes.Clone(e.value)
		}
	}
	return out, nil
}

func (d *driver) ExistsMany(_ context.Context, keys []string) ([]bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]bool, len(keys))
	for i, k := range keys {
		_, out[i] = d.get(k)
	}
	return out, nil
}

// DeleteIf deletes key only while it still holds want, which is what releases
// a read-through lock without releasing somebody else's.
func (d *driver) DeleteIf(_ context.Context, key string, want []byte) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.get(key)
	if !ok || e.members != nil || !bytes.Equal(e.value, want) {
		return false, nil
	}
	delete(d.keys, key)
	return true, nil
}
