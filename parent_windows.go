//go:build windows

package main

import (
	"sync/atomic"
	"syscall"
)

const processSynchronizeAccess = 0x00100000

// openParentLivenessCheck opens the parent process handle once at startup and
// holds it open for the lifetime of the watcher so Windows cannot reuse the
// parent's PID while we monitor it.
func openParentLivenessCheck(expectedPPID int) (func() bool, func()) {
	if expectedPPID <= 1 {
		return func() bool { return false }, func() {}
	}
	handle, err := syscall.OpenProcess(processSynchronizeAccess, false, uint32(expectedPPID))
	if err != nil {
		return func() bool { return false }, func() {}
	}
	var closed atomic.Bool
	closeFn := func() {
		if closed.CompareAndSwap(false, true) {
			_ = syscall.CloseHandle(handle)
		}
	}
	alive := func() bool {
		if closed.Load() {
			return false
		}
		event, err := syscall.WaitForSingleObject(handle, 0)
		if err != nil {
			return false
		}
		return event == syscall.WAIT_TIMEOUT
	}
	return alive, closeFn
}
