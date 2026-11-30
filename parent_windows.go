//go:build windows

package main

import (
	"errors"
	"syscall"
)

// openParentLivenessCheck acquires a handle to the parent process once at
// startup so Windows cannot reuse the parent's PID while we monitor it.
// If SYNCHRONIZE is denied by the parent's security descriptor, it falls back
// to PROCESS_QUERY_LIMITED_INFORMATION + GetExitCodeProcess, and treats
// ERROR_ACCESS_DENIED on a live process as alive rather than falsely dead.
func openParentLivenessCheck(expectedPPID int) (func() bool, func()) {
	return newWindowsParentCheck(
		expectedPPID,
		func(access uint32, pid uint32) (uintptr, error) {
			h, err := syscall.OpenProcess(access, false, pid)
			return uintptr(h), err
		},
		func(h uintptr) (bool, error) {
			event, err := syscall.WaitForSingleObject(syscall.Handle(h), 0)
			if err != nil {
				return false, err
			}
			return event == syscall.WAIT_TIMEOUT, nil
		},
		func(h uintptr) (bool, error) {
			var code uint32
			if err := syscall.GetExitCodeProcess(syscall.Handle(h), &code); err != nil {
				return false, err
			}
			return code == processStillActive, nil
		},
		func(h uintptr) {
			_ = syscall.CloseHandle(syscall.Handle(h))
		},
		func(err error) bool {
			return errors.Is(err, syscall.ERROR_ACCESS_DENIED)
		},
	)
}
