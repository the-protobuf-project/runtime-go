package updates

import (
	"time"

	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// Capabilities is what a device can do, a bit for each.
type Capabilities uint32

// The capabilities.
const (
	CanResume      Capabilities = 1 << iota // go on with an upload at an offset
	CanTrial                                // start an image once on trial
	CanRollBack                             // go back in a trial
	HasEd25519                              // check Ed25519 signatures
	HasECDSAP256                            // check ECDSA P-256 signatures
	ConfirmsByHost                          // take a confirm from the updater
	ConfirmsBySelf                          // confirm by its own health check
)

// Has reports whether every bit of c is set.
func (d Capabilities) Has(c Capabilities) bool { return d&c == c }

// Device is what a device says about itself.
type Device struct {
	Product         [16]byte
	Hardware        int // the hardware revision, 0 to 31
	Running         Version
	Confirmed       bool   // the running image is not on trial
	SecurityVersion uint32 // the lowest security version that it takes
	Capabilities    Capabilities
	MaxChunk        int
	SlotSize        int64 // the largest image it holds
	EraseSize       int64
}

// AttemptStatus is what a device knows of an attempt.
type AttemptStatus struct {
	ID              uint32 // 0: the device has no attempt
	State           State
	Reason          Reason
	Offset, Size    int64 // bytes held, bytes of the image
	From, To        Version
	ImageDigest     [32]byte
	SecurityVersion uint32
	ResetReason     int // a number of the platform, for a rollback
}

// Status is the answer of [Host.Status].
type Status struct {
	Device  Device
	Attempt AttemptStatus
}

// Reply is the answer of a device to an offer or an apply.
type Reply struct {
	Decision  Decision
	Reason    Reason
	State     State
	Offset    int64         // offer: where the upload goes on
	ChunkSize int           // offer: the bytes of each chunk
	Current   uint32        // offer: the attempt in the way, for ReasonAttemptActive
	Retry     time.Duration // offer: when to ask again, for ReasonBusy and ReasonBatteryLow
}

func versionOf(v *updatesv1.Version) Version {
	return Version{Major: uint8(v.GetMajor()), Minor: uint8(v.GetMinor()), Revision: uint16(v.GetRevision()), Build: uint32(v.GetBuild())}
}

func deviceOf(d *updatesv1.DeviceInfo) Device {
	out := Device{
		Hardware: int(d.GetHwRev()), Running: versionOf(d.GetRunningVersion()), Confirmed: d.GetRunningConfirmed(), SecurityVersion: uint32(d.GetSecurityFloor()),
		Capabilities: Capabilities(d.GetCapabilities()), MaxChunk: int(d.GetMaxChunk()), SlotSize: d.GetSlotCapacity(), EraseSize: d.GetEraseSize(),
	}
	copy(out.Product[:], d.GetProductId())
	return out
}

func attemptOf(a *updatesv1.AttemptStatus) AttemptStatus {
	out := AttemptStatus{
		ID: uint32(a.GetAttemptId()), State: State(a.GetState()), Reason: Reason(a.GetReason()), Offset: a.GetOffset(), Size: a.GetSize(),
		From: versionOf(a.GetPreviousVersion()), To: versionOf(a.GetTargetVersion()), SecurityVersion: uint32(a.GetSecurityVersion()), ResetReason: int(a.GetResetReason()),
	}
	copy(out.ImageDigest[:], a.GetImageDigest())
	return out
}
