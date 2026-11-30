package main

import "sync/atomic"

const (
	processSynchronizeAccess      = 0x00100000
	processQueryLimitedInfoAccess = 0x1000
	processStillActive            = 259
)

func newWindowsParentCheck(
	expectedPPID int,
	openProcess func(access uint32, pid uint32) (uintptr, error),
	waitAlive func(handle uintptr) (bool, error),
	queryExitAlive func(handle uintptr) (bool, error),
	closeHandle func(handle uintptr),
	isAccessDenied func(error) bool,
) (func() bool, func()) {
	if expectedPPID <= 1 {
		return func() bool { return false }, func() {}
	}
	pid := uint32(expectedPPID)

	if h, err := openProcess(processSynchronizeAccess, pid); err == nil {
		return heldHandleLivenessCheck(h, waitAlive, closeHandle)
	} else if !isAccessDenied(err) {
		return func() bool { return false }, func() {}
	}

	if h, err := openProcess(processQueryLimitedInfoAccess, pid); err == nil {
		return heldHandleLivenessCheck(h, queryExitAlive, closeHandle)
	} else if !isAccessDenied(err) {
		return func() bool { return false }, func() {}
	}

	// Process exists with a restrictive security descriptor denying both
	// SYNCHRONIZE and QUERY_LIMITED_INFORMATION: re-probe on each poll and
	// treat access-denied as alive while treating missing-PID errors as exited.
	return func() bool {
		h, err := openProcess(processQueryLimitedInfoAccess, pid)
		if err == nil {
			alive, qErr := queryExitAlive(h)
			closeHandle(h)
			return qErr == nil && alive
		}
		return isAccessDenied(err)
	}, func() {}
}

func heldHandleLivenessCheck(
	handle uintptr,
	check func(uintptr) (bool, error),
	closeHandle func(uintptr),
) (func() bool, func()) {
	var closed atomic.Bool
	closeFn := func() {
		if closed.CompareAndSwap(false, true) {
			closeHandle(handle)
		}
	}
	alive := func() bool {
		if closed.Load() {
			return false
		}
		ok, err := check(handle)
		return err == nil && ok
	}
	return alive, closeFn
}
