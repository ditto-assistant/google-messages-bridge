//go:build !windows

package main

import (
	"errors"
	"os"
	"syscall"
)

func openParentLivenessCheck(expectedPPID int) (func() bool, func()) {
	return func() bool {
		return isParentAlive(expectedPPID)
	}, func() {}
}

func isParentAlive(expectedPPID int) bool {
	if expectedPPID <= 1 {
		return false
	}
	if os.Getppid() != expectedPPID {
		return false
	}
	err := syscall.Kill(expectedPPID, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
