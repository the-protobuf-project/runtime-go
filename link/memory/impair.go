package memory

import "time"

// Impairment says how a wire spoils the units it carries, as the bad link of
// the C and Kotlin runtimes does. Each probability is per unit, 0..1 (the draw
// has a resolution of one per mille); Seed makes a run replayable: the same
// seed and the same units give the same fates and the same deliveries.
//
// The fates of a unit are drawn in this order, five draws whatever the
// probabilities: drop (the unit is gone), corrupt (one byte is xor-ed with a
// non-zero mask; the length never changes), repeat (a second copy follows),
// reorder (the unit is held and delivered after the next unit, or after
// ReorderHold when none follows), delay (DelayMin..DelayMax is added). The wire
// invents no unit: every delivery is a unit that was sent, at most twice.
type Impairment struct {
	Drop, Repeat, Reorder, Delay, Corrupt float64
	Seed                                  uint64
	// DelayMin and DelayMax bound the extra time of a delayed unit, drawn
	// evenly; DelayMax below DelayMin is read as DelayMin.
	DelayMin, DelayMax time.Duration
	// ReorderHold is how long a unit held for a reorder waits for a unit that
	// overtakes it; zero is read as 20 ms.
	ReorderHold time.Duration
}

// Mild returns the mild profile of the soak of the C runtime for the seed: 1
// per cent of each fate, a delay of 1 to 50 ms, a hold of 20 ms.
func Mild(seed uint64) Impairment {
	return Impairment{Drop: 0.01, Repeat: 0.01, Reorder: 0.01, Delay: 0.01, Corrupt: 0.01,
		Seed: seed, DelayMin: time.Millisecond, DelayMax: 50 * time.Millisecond, ReorderHold: 20 * time.Millisecond}
}

// Harsh returns the harsh profile of the soak: 10 per cent of each fate, a
// delay of 1 to 300 ms, a hold of 50 ms.
func Harsh(seed uint64) Impairment {
	return Impairment{Drop: 0.1, Repeat: 0.1, Reorder: 0.1, Delay: 0.1, Corrupt: 0.1,
		Seed: seed, DelayMin: time.Millisecond, DelayMax: 300 * time.Millisecond, ReorderHold: 50 * time.Millisecond}
}

// ReorderHeavy returns the profile of the soak that only reorders, 30 per cent
// of the units, with a hold of 20 ms.
func ReorderHeavy(seed uint64) Impairment {
	return Impairment{Reorder: 0.3, Seed: seed, DelayMin: time.Millisecond, DelayMax: time.Millisecond,
		ReorderHold: 20 * time.Millisecond}
}

// active reports whether any fate can happen.
func (i Impairment) active() bool {
	return i.Drop > 0 || i.Repeat > 0 || i.Reorder > 0 || i.Delay > 0 || i.Corrupt > 0
}

// rng is splitmix64, the generator of the C bad link, so that a seed and a
// rate give the same fates there and here.
type rng uint64

// next returns the next 32 bits.
func (r *rng) next() uint32 {
	*r += 0x9E3779B97F4A7C15
	z := uint64(*r)
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	z ^= z >> 31
	return uint32(z >> 32)
}

// below returns a number in 0..n-1.
func (r *rng) below(n uint32) uint32 { return uint32(uint64(r.next()) * uint64(n) >> 32) }

// permille is true with the probability p, at a resolution of 1/1000.
func (r *rng) permille(p float64) bool {
	return r.below(1000) < uint32(p*1000+0.5)
}

// mix gives the seed of the second direction of a wire: the two directions
// draw independently, so the order in which the ends send cannot change a fate.
func mix(seed uint64) uint64 {
	r := rng(seed ^ 0xD1B54A32D192ED03)
	return uint64(r.next())<<32 | uint64(r.next())
}
