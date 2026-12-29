package updates

import "strconv"

// Reason says why a device refused an offer, failed an attempt or went back to
// the old image. 1 to 19 are refusals, 20 to 26 failures, 30 to 35 rollbacks.
type Reason uint8

// The reasons.
const (
	ReasonNone                 Reason = 0  // nothing was refused and nothing failed
	ReasonBusy                 Reason = 1  // the application on the device says not now
	ReasonBatteryLow           Reason = 2  // the battery is too low
	ReasonAttemptActive        Reason = 3  // another attempt has not ended
	ReasonTrialPending         Reason = 4  // the running image is still on trial
	ReasonTooManyFailures      Reason = 5  // too many attempts failed since the device started
	ReasonBadManifest          Reason = 6  // the manifest is malformed
	ReasonBadSignature         Reason = 7  // the signature does not verify
	ReasonUnknownKey           Reason = 8  // the device has no key of that id
	ReasonWrongProduct         Reason = 9  // the release is for another product
	ReasonWrongHardware        Reason = 10 // the release is not for this hardware revision
	ReasonWrongAudience        Reason = 11 // the release is for other devices
	ReasonUnsupportedTarget    Reason = 12 // the image index is not 0
	ReasonTooLarge             Reason = 13 // the image does not fit the slot
	ReasonDowngrade            Reason = 14 // the version is older than the one that runs
	ReasonSecurityVersionLow   Reason = 15 // the security version is below the one of the device
	ReasonMinVersion           Reason = 16 // the device must run a newer version first
	ReasonUnsupportedAlgorithm Reason = 17 // the device lacks the signature algorithm
	ReasonUnsupportedPlatform  Reason = 18 // the device cannot start an image on trial
	ReasonSameImage            Reason = 19 // the device runs this image already
	ReasonCancelled            Reason = 20 // the updater cancelled the attempt
	ReasonDigestMismatch       Reason = 21 // the stored image differs from the manifest
	ReasonSignatureRecheck     Reason = 22 // the signature failed when it was checked again
	ReasonSlotError            Reason = 23 // the flash of the slot failed
	ReasonPlatformRejected     Reason = 24 // the platform refused the image
	ReasonStoreError           Reason = 25 // the device could not keep its record
	ReasonBootError            Reason = 26 // the slot could not be marked for the next start
	ReasonTrialReset           Reason = 30 // the device restarted before the confirm
	ReasonHealthFailed         Reason = 31 // the health check of the application failed
	ReasonConfirmTimeout       Reason = 32 // nobody confirmed in time
	ReasonHostRollback         Reason = 33 // the updater asked for the old image
	ReasonNotSwitched          Reason = 34 // the new image never started
	ReasonVersionMismatch      Reason = 35 // the image that started is another version
)

// reasons is the text of each reason.
var reasons = map[Reason]string{
	ReasonNone:                 "none",
	ReasonBusy:                 "busy",
	ReasonBatteryLow:           "battery low",
	ReasonAttemptActive:        "attempt active",
	ReasonTrialPending:         "trial pending",
	ReasonTooManyFailures:      "too many failures",
	ReasonBadManifest:          "bad manifest",
	ReasonBadSignature:         "bad signature",
	ReasonUnknownKey:           "unknown key",
	ReasonWrongProduct:         "wrong product",
	ReasonWrongHardware:        "wrong hardware",
	ReasonWrongAudience:        "wrong audience",
	ReasonUnsupportedTarget:    "unsupported target",
	ReasonTooLarge:             "too large",
	ReasonDowngrade:            "downgrade",
	ReasonSecurityVersionLow:   "security version low",
	ReasonMinVersion:           "min version",
	ReasonUnsupportedAlgorithm: "unsupported alg",
	ReasonUnsupportedPlatform:  "unsupported platform",
	ReasonSameImage:            "same image",
	ReasonCancelled:            "cancelled",
	ReasonDigestMismatch:       "digest mismatch",
	ReasonSignatureRecheck:     "signature recheck",
	ReasonSlotError:            "slot error",
	ReasonPlatformRejected:     "platform rejected",
	ReasonStoreError:           "store error",
	ReasonBootError:            "boot error",
	ReasonTrialReset:           "trial reset",
	ReasonHealthFailed:         "health failed",
	ReasonConfirmTimeout:       "confirm timeout",
	ReasonHostRollback:         "host rollback",
	ReasonNotSwitched:          "not switched",
	ReasonVersionMismatch:      "version mismatch",
}

// String is the reason in words.
func (r Reason) String() string { return textOf(reasons, r) }

// MarshalText makes a Reason a string in JSON.
func (r Reason) MarshalText() ([]byte, error) { return []byte(r.String()), nil }

// textOf is the text of v, else its number: a newer device may send a value that this version does not know.
func textOf[K ~uint8](texts map[K]string, v K) string {
	if s, ok := texts[v]; ok {
		return s
	}
	return strconv.Itoa(int(v))
}
