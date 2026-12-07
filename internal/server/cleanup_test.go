package server

import (
	"errors"
	"reflect"
	"testing"
)

func TestCleanupStackRunsInReverseOrderAndReturnsErrors(t *testing.T) {
	firstErr := errors.New("first cleanup failed")
	secondErr := errors.New("second cleanup failed")
	var got []int

	var stack cleanupStack
	stack.push("first", func() error {
		got = append(got, 1)
		return firstErr
	})
	stack.push("second", func() error {
		got = append(got, 2)
		return secondErr
	})

	err := stack.run()
	if !reflect.DeepEqual(got, []int{2, 1}) {
		t.Fatalf("cleanup order = %v, want [2 1]", got)
	}
	if !errors.Is(err, firstErr) || !errors.Is(err, secondErr) {
		t.Fatalf("cleanup error = %v, want both cleanup errors", err)
	}
	if err := stack.run(); err != nil {
		t.Fatalf("second cleanup run = %v, want nil", err)
	}
}
