package kv_test

import "testing"

// Sanity-check the checker itself: it must reject impossible histories.
func TestCheckerRejectsStaleRead(t *testing.T) {
	// write(a) completes, THEN write(b) completes, THEN a read returns "a".
	bad := []histOp{
		{isWrite: true, val: "a", found: true, call: 1, ret: 2},
		{isWrite: true, val: "b", found: true, call: 3, ret: 4},
		{val: "a", found: true, call: 5, ret: 6},
	}
	if linearizable(bad) {
		t.Fatal("checker accepted a stale read")
	}
	// Overlapping write and read: either outcome is legal.
	ok := []histOp{
		{isWrite: true, val: "a", found: true, call: 1, ret: 10},
		{val: "a", found: true, call: 2, ret: 3},
	}
	if !linearizable(ok) {
		t.Fatal("checker rejected a legal concurrent history")
	}
}
