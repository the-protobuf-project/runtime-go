package sim

import (
	"math/rand"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// faults are the faults of a bus: each takes a frame from the hearers (it is on the bus, acknowledged,
// and confirmed to the sender, but not delivered), or changes it so that it is delivered as a good frame.
type faults struct {
	rng      *rand.Rand
	permille int
	loseNext map[int]int
	loseNth  map[int]int // the frame of the node that is lost when this reaches 1
	corrupt  map[int]int
	loseID   map[uint32]uint64 // identifier of 29 bits or of 11, to the time in us until which it is lost
	lost     int
}

// LoseRate loses each frame of the bus with probability permille / 1000, drawn from a generator seeded with seed.
func (b *Bus) LoseRate(permille int, seed int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults.permille = permille
	b.faults.rng = rand.New(rand.NewSource(seed))
}

// LoseNext loses the next n frames that node sends.
func (b *Bus) LoseNext(node, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.faults.loseNext == nil {
		b.faults.loseNext = map[int]int{}
	}
	b.faults.loseNext[node] = n
}

// LoseNth loses the nth frame that node sends from now (1 is the next one) and no other.
func (b *Bus) LoseNth(node, nth int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.faults.loseNth == nil {
		b.faults.loseNth = map[int]int{}
	}
	b.faults.loseNth[node] = nth
}

// LoseID loses every frame of an identifier until untilMs (manual mode).
func (b *Bus) LoseID(id uint32, untilMs uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.faults.loseID == nil {
		b.faults.loseID = map[uint32]uint64{}
	}
	b.faults.loseID[id] = untilMs * 1000
}

// CorruptNext changes the middle data byte of the next frame of the node: it is delivered as a good
// frame, as when a corruption passes the CRC of the frame (spec.md 4.8, "Facts: integrity").
func (b *Bus) CorruptNext(node int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.faults.corrupt == nil {
		b.faults.corrupt = map[int]int{}
	}
	b.faults.corrupt[node]++
}

// Lost is how many frames the faults took from the hearers.
func (b *Bus) Lost() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.faults.lost
}

// Replay delivers the last frame that node sent to every other node again: an old frame that a controller
// kept, arriving after a session has changed.
func (b *Bus) Replay(node int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	src := b.nodes[node]
	if src.last == nil {
		return
	}
	for _, n := range b.nodes {
		if n != src && (n.state == can.ErrorActive || n.state == can.ErrorPassive) {
			f := *src.last
			f.Data = append([]byte(nil), f.Data...)
			n.receive(f)
		}
	}
}

// apply decides the fate of a frame that node sent: false when it is lost to the hearers.
func (f *faults) apply(node int, fr can.Frame, endUs uint64) (can.Frame, bool) {
	fr.Data = append([]byte(nil), fr.Data...)
	until, byID := f.loseID[fr.ID]
	nth := f.loseNth[node] > 0
	if nth {
		f.loseNth[node]--
	}
	switch {
	case nth && f.loseNth[node] == 0:
	case f.loseNext[node] > 0:
		f.loseNext[node]--
	case byID && endUs < until:
	case f.permille > 0 && f.rng.Intn(1000) < f.permille:
	default:
		if f.corrupt[node] > 0 && len(fr.Data) > 0 {
			f.corrupt[node]--
			fr.Data[len(fr.Data)/2] ^= 0x01
		}
		return fr, true
	}
	f.lost++
	return fr, false
}
