package isotp

import (
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// ErrBusy is returned by [Sender.Start] while a unit is on its way.
var ErrBusy = errors.New("link/can: a unit is on its way")

func bad(format string, a ...any) error {
	return fmt.Errorf("link/can: "+format+": %w", append(a, core.ErrInvalidArgument)...)
}

// CheckFC refuses a BS above 255 or an STmin above 127: a Link receiver announces whole milliseconds.
func CheckFC(bs, stmin int) error {
	if bs < 0 || bs > 255 || stmin < 0 || stmin > 127 {
		return bad("BS %d or STmin %d out of 0..255 and 0..127", bs, stmin)
	}
	return nil
}

// CheckFixed refuses a priority above 7 or an address above 255.
func CheckFixed(p, ta, sa int) error {
	if p < 0 || p > 7 || ta < 0 || ta > 255 || sa < 0 || sa > 255 {
		return bad("priority %d or address %d, %d out of range", p, ta, sa)
	}
	return nil
}

// CheckPair refuses own equal to peer and any number that [CheckFixed] refuses (p is this node's priority, q the peer's).
func CheckPair(own, peer, p, q int) error {
	if own == peer {
		return bad("own address %d equals the peer's", own)
	}
	if err := CheckFixed(p, peer, own); err != nil {
		return err
	}
	return CheckFixed(q, own, peer)
}

// CheckUnit refuses a unit size below 24 or above 65535.
func CheckUnit(u int) error {
	if u < MinUnit || u > MaxUnit {
		return bad("unit size %d outside %d..%d", u, MinUnit, MaxUnit)
	}
	return nil
}

// CheckExplicit refuses an explicit pair of identifiers: bits that are not 11 or 29,
// an identifier above its format, or two equal ones.
func CheckExplicit(tx, rx uint32, bits int) error {
	top := uint32(0x7FF)
	if bits == 29 {
		top = 0x1FFFFFFF
	}
	if (bits != 11 && bits != 29) || tx == rx || tx > top || rx > top {
		return bad("identifiers %#x and %#x for %d bits", tx, rx, bits)
	}
	return nil
}

// CheckTXDL refuses a TX_DL that is not valid for the format: 8 for classic, one of 8, 12, 16, 20, 24, 32, 48 and 64 for FD.
func CheckTXDL(fd bool, txdl int) error {
	if txdl < 8 || txdl > MaxFrame || (fd && FdLen(txdl) != txdl) || (!fd && txdl != 8) {
		return bad("TX_DL %d (fd %t)", txdl, fd)
	}
	return nil
}
