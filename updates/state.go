package updates

// State is where an attempt is on the device.
type State uint8

// The states. Confirmed, RolledBack and Failed end an attempt.
const (
	StateUnknown     State = 0
	StateIdle        State = 1 // the device has no attempt
	StateOffered     State = 2 // the offer was taken; no byte yet
	StateDownloading State = 3
	StateVerifying   State = 4 // every byte is there; the device reads them back
	StateReady       State = 5 // verified; waits for the apply
	StateSwitching   State = 6 // about to restart into the new image
	StateTrial       State = 7 // the new image runs and is not confirmed
	StateConfirmed   State = 8
	StateRolledBack  State = 9 // the old image runs again
	StateFailed      State = 10
)

var states = map[State]string{
	StateUnknown: "unknown", StateIdle: "idle", StateOffered: "offered", StateDownloading: "downloading", StateVerifying: "verifying", StateReady: "ready",
	StateSwitching: "switching", StateTrial: "trial", StateConfirmed: "confirmed", StateRolledBack: "rolled back", StateFailed: "failed",
}

// String is the state in words.
func (s State) String() string { return textOf(states, s) }

// MarshalText makes a State a string in JSON.
func (s State) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Ended reports whether an attempt in this state is over.
func (s State) Ended() bool { return s == StateConfirmed || s == StateRolledBack || s == StateFailed }

// Decision is the answer of a device to an offer or an apply.
type Decision uint8

// The decisions.
const (
	DecisionUnknown         Decision = 0
	DecisionAccepted        Decision = 1
	DecisionAlreadyAccepted Decision = 2 // the same attempt was taken before; nothing new starts
	DecisionRefused         Decision = 3 // the Reason says why
)

var decisions = map[Decision]string{DecisionUnknown: "unknown", DecisionAccepted: "accepted", DecisionAlreadyAccepted: "already accepted", DecisionRefused: "refused"}

// String is the decision in words.
func (d Decision) String() string { return textOf(decisions, d) }

// Outcome is how a run ended for the updater.
type Outcome uint8

// The outcomes. Each number is the one that the C host gives.
const (
	OutcomeNone        Outcome = 0  // the run goes on
	OutcomeConfirmed   Outcome = 1  // the new image is permanent
	OutcomeRolledBack  Outcome = 2  // the old image runs again
	OutcomeFailed      Outcome = 3  // the attempt ended before the restart
	OutcomeCancelled   Outcome = 4  // [Host.Cancel] ended it
	OutcomeStalled     Outcome = 5  // three uploads in a row gained no byte
	OutcomeUnreachable Outcome = 6  // the device did not answer within the limits of the run
	OutcomeRefused     Outcome = 7  // the device refused the offer
	OutcomeLost        Outcome = 8  // the device no longer knows the attempt
	OutcomeForeign     Outcome = 9  // another attempt is active on the device; it was not touched
	OutcomeReady       Outcome = 10 // sent and verified, and the run was asked not to apply it
	OutcomeTrial       Outcome = 11 // on trial, and the run was asked to leave it there
	OutcomeUnsupported Outcome = 12 // the device has no updates service, or its link no streaming
)

var outcomes = map[Outcome]string{
	OutcomeNone: "none", OutcomeConfirmed: "confirmed", OutcomeRolledBack: "rolled back", OutcomeFailed: "failed", OutcomeCancelled: "cancelled", OutcomeStalled: "stalled",
	OutcomeUnreachable: "unreachable", OutcomeRefused: "refused", OutcomeLost: "lost", OutcomeForeign: "foreign", OutcomeReady: "ready", OutcomeTrial: "trial",
	OutcomeUnsupported: "unsupported",
}

// String is the outcome in words.
func (o Outcome) String() string { return textOf(outcomes, o) }

// MarshalText makes an Outcome a string in JSON.
func (o Outcome) MarshalText() ([]byte, error) { return []byte(o.String()), nil }
