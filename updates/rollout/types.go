package rollout

import "github.com/the-protobuf-project/runtime-go/updates"

// Device is a device as the program knows it. Facts from the device only ever hold an offer back.
type Device struct {
	ID              string // the name in the program, 1 to 64 bytes; it must not change
	Product         [16]byte
	Hardware        int // 0 to 31
	Running         updates.Version
	SecurityVersion uint32 // the lowest that the device takes
	Audience        [16]byte
	Groups          []string // up to 8, from the program's own list and never from the device
	Failures        uint32   // attempts for this release that failed or rolled back
	LastFailure     int64    // the time of the last, UTC seconds
}

// Release is what the policy needs of a release.
type Release struct {
	ID        string // the name in the catalog, 1 to 32 bytes
	Manifest  updates.Manifest
	Withdrawn bool // the publisher took it back
}

// Stage opens the release for a share of the devices at a time.
type Stage struct {
	At    int64 // UTC seconds, rising from stage to stage
	Share int   // of 10000: 100 is one percent; it never falls
}

// Rule is met when at least MinSample attempts ended and more than MaxFailures of 10000 of them failed.
type Rule struct {
	MinSample   uint32 // at least 1
	MaxFailures int    // of 10000; 10000 is never met
}

// Policy is what the operator wants.
type Policy struct {
	Salt         string   // changes which devices come first; empty is the id of the release
	TestGroups   []string // always offered the release, whatever the stages say
	OnlyGroups   []string // when not empty, nobody else is offered it
	DenyGroups   []string // never offered it
	Stages       []Stage  // up to 8; with none, only the test groups are offered the release
	Paused       bool
	MaxAttempts  int   // failed attempts for each device, 1 to 10
	RetryBackoff int64 // seconds after each failure, up to 30 days
	Pause        Rule  // met: hold back while it is met
	Stop         Rule  // met: hold back, and advise to withdraw the release
}

// Fleet counts the attempts of this release that ended, and those that failed or rolled back.
type Fleet struct{ Ended, Failed uint32 }

// Input is everything that a decision depends on.
type Input struct {
	Device  Device
	Release Release
	Policy  Policy
	Fleet   Fleet
	Now     int64 // UTC seconds
}

// Decision is the answer, with its reason.
type Decision struct {
	Offer       bool
	Reason      Reason
	Bucket      int   // of the device, 0 to 9999
	Next        int64 // when the answer can change by itself, UTC seconds; 0: only when an input changes
	SuggestStop bool  // the stop rule is met: withdraw the release
}

// Reason names the rule that decided.
type Reason string

// The reasons, in the order in which the rules are tried.
const (
	InvalidPolicy        Reason = "HOLD_INVALID_POLICY" // a limit of an input is broken
	Withdrawn            Reason = "HOLD_WITHDRAWN"
	NotApplicable        Reason = "HOLD_NOT_APPLICABLE" // another product, hardware or audience, or too low a security version
	AlreadyCurrent       Reason = "HOLD_ALREADY_CURRENT"
	NeedsIntermediate    Reason = "HOLD_NEEDS_INTERMEDIATE" // the device must take another release first
	DeniedGroup          Reason = "HOLD_DENIED_GROUP"
	NotInAudience        Reason = "HOLD_NOT_IN_AUDIENCE" // not in one of OnlyGroups
	AttemptsExhausted    Reason = "HOLD_ATTEMPTS_EXHAUSTED"
	Backoff              Reason = "HOLD_BACKOFF" // too soon after a failure
	Paused               Reason = "HOLD_PAUSED"
	StoppedByFailureRate Reason = "HOLD_STOPPED_BY_FAILURE_RATE"
	PausedByFailureRate  Reason = "HOLD_PAUSED_BY_FAILURE_RATE"
	TestGroup            Reason = "OFFER_TEST_GROUP"
	NotOpen              Reason = "HOLD_NOT_OPEN" // no stage is open yet
	InStage              Reason = "OFFER_IN_STAGE"
	NotInStage           Reason = "HOLD_NOT_IN_STAGE"
)
