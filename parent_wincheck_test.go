package main

import (
	"errors"
	"testing"
)

func TestNewWindowsParentCheckHandlesAccessDeniedAndExit(t *testing.T) {
	errDenied := errors.New("access denied")
	errMissing := errors.New("not found")
	isDenied := func(err error) bool { return errors.Is(err, errDenied) }

	t.Run("falls back to query limited info when synchronize is denied", func(t *testing.T) {
		stillAlive := true
		closedCount := 0
		alive, closeFn := newWindowsParentCheck(
			4242,
			func(access uint32, _ uint32) (uintptr, error) {
				if access == processSynchronizeAccess {
					return 0, errDenied
				}
				return 99, nil
			},
			func(uintptr) (bool, error) {
				t.Fatal("waitAlive should not be called when SYNCHRONIZE was denied")
				return false, nil
			},
			func(h uintptr) (bool, error) {
				if h != 99 {
					t.Fatalf("unexpected handle %d", h)
				}
				return stillAlive, nil
			},
			func(uintptr) { closedCount++ },
			isDenied,
		)
		defer closeFn()

		if !alive() {
			t.Fatal("expected live parent to report alive via QUERY_LIMITED_INFORMATION")
		}
		stillAlive = false
		if alive() {
			t.Fatal("expected exited parent to report dead")
		}
		closeFn()
		if closedCount != 1 {
			t.Fatalf("expected handle closed once, got %d", closedCount)
		}
	})

	t.Run("treats persistent access denied as alive until pid disappears", func(t *testing.T) {
		parentExists := true
		alive, closeFn := newWindowsParentCheck(
			4242,
			func(uint32, uint32) (uintptr, error) {
				if parentExists {
					return 0, errDenied
				}
				return 0, errMissing
			},
			func(uintptr) (bool, error) { return false, nil },
			func(uintptr) (bool, error) { return false, nil },
			func(uintptr) {},
			isDenied,
		)
		defer closeFn()

		if !alive() {
			t.Fatal("expected inaccessible live parent to report alive")
		}
		parentExists = false
		if alive() {
			t.Fatal("expected missing parent pid to report dead")
		}
	})

	t.Run("treats missing pid as immediately dead", func(t *testing.T) {
		alive, closeFn := newWindowsParentCheck(
			4242,
			func(uint32, uint32) (uintptr, error) { return 0, errMissing },
			func(uintptr) (bool, error) { return false, nil },
			func(uintptr) (bool, error) { return false, nil },
			func(uintptr) {},
			isDenied,
		)
		defer closeFn()

		if alive() {
			t.Fatal("expected missing pid to report dead")
		}
	})
}
