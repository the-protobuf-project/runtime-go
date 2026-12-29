package rollout

import "math"

// The limits of the inputs. One that is broken holds the offer: the function
// cannot tell a wrong report from a wrong policy.
const (
	maxID, maxName          = 64, 32
	maxGroups               = 8
	maxStages               = 8
	hardwareRevisions       = 32
	maxAttempts             = 10
	maxBackoff              = 30 * 24 * 3600
	latest            int64 = math.MaxInt64 - maxBackoff // a time that a backoff can be added to
)

// valid reports whether every input is within its limits.
func (in *Input) valid() bool {
	d, p := &in.Device, &in.Policy
	return within(len(d.ID), 1, maxID) && within(d.Hardware, 0, hardwareRevisions-1) && names(d.Groups) && d.LastFailure >= 0 && d.LastFailure <= latest &&
		within(len(in.Release.ID), 1, maxName) &&
		len(p.Salt) <= maxName && names(p.TestGroups) && names(p.OnlyGroups) && names(p.DenyGroups) && rising(p.Stages) &&
		within(p.MaxAttempts, 1, maxAttempts) && p.RetryBackoff >= 0 && p.RetryBackoff <= maxBackoff && p.Pause.valid() && p.Stop.valid() &&
		in.Fleet.Failed <= in.Fleet.Ended && in.Now >= 0
}

func (r Rule) valid() bool { return r.MinSample >= 1 && within(r.MaxFailures, 0, all) }

func within(n, low, high int) bool { return n >= low && n <= high }

func names(list []string) bool {
	for _, s := range list {
		if !within(len(s), 1, maxName) {
			return false
		}
	}
	return len(list) <= maxGroups
}

// rising reports whether the times of the stages rise and their shares do not fall.
func rising(stages []Stage) bool {
	for i, s := range stages {
		if s.At < 0 || !within(s.Share, 0, all) || i > 0 && (s.At <= stages[i-1].At || s.Share < stages[i-1].Share) {
			return false
		}
	}
	return len(stages) <= maxStages
}
