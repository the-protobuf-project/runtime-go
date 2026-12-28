package sim

import "github.com/the-protobuf-project/runtime-go/link/can"

// Bits counts the bits of a frame with no stuff bits: at the nominal rate and, for an FD frame
// with the bit rate switch, at the data rate. A classic frame of n data bytes has 47 + 8n bits with
// an 11-bit identifier and 67 + 8n with a 29-bit one, the 3 bits of intermission included (spec.md
// 4.8, table of times). An FD frame has 30 bits at the nominal rate (50 with a 29-bit identifier)
// and 1 + 4 + 8n + 4 + CRC at the data rate, the CRC being 22 bits up to 16 bytes and 27 above, the
// fixed stuff bits in; without BRS all of it is at the nominal rate. From memory of ISO 11898-1.
func Bits(f can.Frame) (nominal, data int) {
	n := len(f.Data)
	if !f.FD {
		if f.Ext {
			return 67 + 8*n, 0
		}
		return 47 + 8*n, 0
	}
	nominal = 30
	if f.Ext {
		nominal = 50
	}
	crc := 22
	if n > 16 {
		crc = 27
	}
	data = 1 + 4 + 8*n + 4 + crc
	if !f.BRS {
		return nominal + data, 0
	}
	return nominal, data
}

// WorstStuff is the most stuff bits a classic frame can have (spec.md 4.8): (33 + 8n) / 4 with an
// 11-bit identifier and (53 + 8n) / 4 with a 29-bit one; 0 for an FD frame, which this model does not count.
func WorstStuff(f can.Frame) int {
	if f.FD {
		return 0
	}
	if f.Ext {
		return (53 + 8*len(f.Data)) / 4
	}
	return (33 + 8*len(f.Data)) / 4
}

// micros is the time of a frame on a bus in microseconds, rounded up.
func micros(f can.Frame, rate, dataRate int, stuffing bool) uint64 {
	nom, dat := Bits(f)
	if stuffing {
		nom += WorstStuff(f)
	}
	us := (uint64(nom)*1_000_000 + uint64(rate) - 1) / uint64(rate)
	if dat > 0 {
		us += (uint64(dat)*1_000_000 + uint64(dataRate) - 1) / uint64(dataRate)
	}
	return us
}
