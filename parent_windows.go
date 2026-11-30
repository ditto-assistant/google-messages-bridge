//go:build windows

package main

import "syscall"

const processSynchronizeAccess = 0x00100000

func isParentAlive(expectedPPID int) bool {
	if expectedPPID <= 1 {
		return false
	}
	handle, err := syscall.OpenProcess(processSynchronizeAccess, false, uint32(expectedPPID))
	if err != nil {
		return false
	}
	defer func() {
		_ = syscall.CloseHandle(handle)
	}()
	event, err := syscall.WaitForSingleObject(handle, 0)
	if err != nil {
		return false
	}
	return event == syscall.WAIT_TIMEOUT
}
