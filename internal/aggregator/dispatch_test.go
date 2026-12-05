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
	drain.DispatchNS, drain.ExpectedMReq = &zero, &zero
	part := row(t, "r", "w2", 0, 1)
	half := int64(time.Second / 2)
	part.DispatchNS = &half
	legacy := row(t, "r", "w2", 1, 1)
	legacy.DispatchNS, legacy.ExpectedMReq = nil, nil // stored before version 4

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

// Expected releases are summed across snapshots and workers, whatever each
// worker's rate was in each second, and the ratio is taken once on the
// sums.
func TestMergedExpectedReleases(t *testing.T) {
	ptr := func(v int64) *int64 { return &v }
	// w1 ran at 100/s, then stepped to 300/s halfway through its second
	// second; w2 kept up at 100/s, then fell behind. The drain adds nothing.
	w1a := row(t, "r", "w1", 0, 1, 2)
	w1a.Intended, w1a.ExpectedMReq = 2, ptr(2_000)
	w1b := row(t, "r", "w1", 1, 1, 2, 3, 4)
	w1b.ExpectedMReq = ptr(4_000)
	w2a := row(t, "r", "w2", 0, 1)
	w2a.ExpectedMReq = ptr(1_000)
	w2b := row(t, "r", "w2", 1, 1)
	w2b.ExpectedMReq = ptr(2_000) // scheduled two, released one
	drain := row(t, "r", "w2", 2)
	drain.DispatchNS, drain.ExpectedMReq = ptr(0), ptr(0)

	m := NewMerged()
	if m.ExpectedMReq() != nil {
		t.Error("nothing merged: expected releases should be unmeasured")
	}
	for _, r := range []store.SnapshotRow{w1a, w1b, w2a, w2b, drain} {
		if err := m.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	e := m.ExpectedMReq()
	if e == nil || *e != 9_000 {
		t.Fatalf("expected releases = %v mreq, want 9000", e)
	}
	if r := float64(m.Intended) / (float64(*e) / 1000); r < 0.888 || r > 0.889 {
		t.Errorf("intended ÷ expected = %.4f, want 8/9", r)
	}

	legacy := row(t, "r", "w2", 3, 1)
	legacy.ExpectedMReq = nil // stored before version 5
	if err := m.Add(legacy); err != nil {
		t.Fatal(err)
	}
	if e := m.ExpectedMReq(); e != nil {
		t.Errorf("expected releases = %d with a pre-v5 snapshot merged, want unmeasured", *e)
	}

	bad := row(t, "r", "w1", 2, 1)
	bad.DispatchNS = ptr(0)
	if err := NewMerged().Add(bad); err == nil {
		t.Error("expected releases without a dispatch window were merged")
	}
}

func TestSameSnapshotComparesExpectedAndTarget(t *testing.T) {
	a := row(t, "r", "w1", 0, 1)
	for name, mut := range map[string]func(*store.SnapshotRow){
		"expected releases": func(r *store.SnapshotRow) { v := *r.ExpectedMReq + 1; r.ExpectedMReq = &v },
		"target rate":       func(r *store.SnapshotRow) { v := *r.TargetMRate * 2; r.TargetMRate = &v },
		"missing expected":  func(r *store.SnapshotRow) { r.ExpectedMReq = nil },
	} {
		b := row(t, "r", "w1", 0, 1)
		mut(&b)
		if sameSnapshot(a, b) {
			t.Errorf("a different %s under the same seq was taken as a redelivery", name)
		}
	}
}
