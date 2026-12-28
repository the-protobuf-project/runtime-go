package trace

// Joined is the two records of one call or publish: the one of the end that
// issued it and the one of the end that served it. One of them is nil when the
// other end has no record: the join never drops a record it cannot pair
// (docs/tracing-adapters.md, section 4).
type Joined struct {
	Key    Key
	Issuer *Record // side 0
	Server *Record // side 1
}

// Matched reports whether both ends have a record.
func (j Joined) Matched() bool { return j.Issuer != nil && j.Server != nil }

// Join pairs the records of two ends. A call is paired by its Key, the caller's
// nonce and the call id; so is a publish, by the sender's nonce, channel, space
// and seq. Records with one key are paired in the order they started, which is
// exact for calls (an id is reused only after the call ends) and for
// acknowledged publishes (in order, at most once), and the best that can be
// said for best-effort ones, which can be lost or repeated and whose seq
// repeats after 256 messages: one that finds no partner is reported alone.
// The clocks of the two ends are never compared. The result lists first the
// calls that a issued, then those that b issued.
func Join(a, b []Record) []Joined {
	return append(pair(a, b), pair(b, a)...)
}

// pair joins the records that issued of one end with the records that served of the other.
func pair(issuer, server []Record) []Joined {
	waiting := map[Key][]*Record{}
	var order []Key
	for i := range server {
		if s := &server[i]; s.Side == 1 {
			k := s.Key()
			if len(waiting[k]) == 0 {
				order = append(order, k)
			}
			waiting[k] = append(waiting[k], s)
		}
	}
	var out []Joined
	for i := range issuer {
		r := &issuer[i]
		if r.Side != 0 {
			continue
		}
		j := Joined{Key: r.Key(), Issuer: r}
		if q := waiting[j.Key]; len(q) > 0 {
			j.Server, waiting[j.Key] = q[0], q[1:]
		}
		out = append(out, j)
	}
	for _, k := range order {
		for _, s := range waiting[k] {
			out = append(out, Joined{Key: k, Server: s})
		}
	}
	return out
}
