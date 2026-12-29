package clock

import (
	"syscall"
	"unsafe"
)

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	counter  = kernel32.NewProc("QueryPerformanceCounter")
	perSec   = frequency()
)

// frequency returns the counts of the performance counter in a second, which is fixed while the system runs.
func frequency() int64 {
	var f int64
	_, _, _ = syscall.SyscallN(kernel32.NewProc("QueryPerformanceFrequency").Addr(), uintptr(unsafe.Pointer(&f)))
	return max(f, 1) // it cannot fail since Windows XP
}

// Now returns the moment now.
func Now() Mark {
	var n int64
	_, _, _ = syscall.SyscallN(counter.Addr(), uintptr(unsafe.Pointer(&n)))
	return Mark(n/perSec*1e9 + n%perSec*1e9/perSec) // in two parts: n*1e9 does not fit
}
