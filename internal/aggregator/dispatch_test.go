package aggregator

import (
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/store"
)

func TestMergedDispatchWindow(t *testing.T) {
	full := row(t, "r", "w1", 0, 1, 2, 3)
	drain := row(t, "r", "w1", 1) // released nothing, spent the second draining
	zero := int64(0)
	drain.DispatchNS = &zero
	part := row(t, "r", "w2", 0, 1)
	half := int64(time.Second / 2)
	part.DispatchNS = &half
	legacy := row(t, "r", "w2", 1, 1)
	legacy.DispatchNS = nil // stored before version 4

	m := NewMerged()
	if m.DispatchNS() != nil {
		t.Error("nothing merged: dispatch window should be unmeasured")
	}
	for _, r := range []store.SnapshotRow{full, drain, part} {
		if err := m.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	// The drain-only second adds neither releases nor dispatch time.
	if d := m.DispatchNS(); d == nil || *d != int64(time.Second+time.Second/2) {
		t.Errorf("dispatch window = %v, want 1.5s", d)
	}
	if err := m.Add(legacy); err != nil {
		t.Fatal(err)
	}
	if d := m.DispatchNS(); d != nil {
		t.Errorf("dispatch window = %d with a pre-v4 snapshot merged, want unmeasured", *d)
	}
}

func TestMergedRejectsDispatchOutsideInterval(t *testing.T) {
	r := row(t, "r", "w1", 0, 1)
	over := r.IntervalNS + 1
	r.DispatchNS = &over
	if err := NewMerged().Add(r); err == nil {
		t.Error("a dispatch window longer than its interval was merged")
	}
}

func TestSameSnapshotComparesDispatchWindow(t *testing.T) {
	a := row(t, "r", "w1", 0, 1)
	b := row(t, "r", "w1", 0, 1)
	if !sameSnapshot(a, b) {
		t.Fatal("identical snapshots differ")
	}
	other := *b.DispatchNS - 1
	b.DispatchNS = &other
	if sameSnapshot(a, b) {
		t.Error("a different dispatch window under the same seq was taken as a redelivery")
	}
	b.DispatchNS = nil
	if sameSnapshot(a, b) {
		t.Error("a missing dispatch window was taken as equal to a reported one")
	}
}
