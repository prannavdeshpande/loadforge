package aggregator

import (
	"math"
	"testing"

	"github.com/loadforge/loadforge/internal/runstate"
)

func TestNearestRank(t *testing.T) {
	seq := func(n int) []float64 {
		xs := make([]float64, n)
		for i := range xs {
			xs[n-1-i] = float64(i + 1) // reversed: NearestRank sorts
		}
		return xs
	}
	for _, c := range []struct {
		xs   []float64
		q    float64
		want float64
	}{
		{[]float64{42}, 0.95, 42},
		{seq(20), 0.95, 19},  // ceil(19) = 19th value
		{seq(100), 0.95, 95}, // ceil(95) = 95th
		{seq(10), 0.95, 10},  // ceil(9.5) = 10th: never interpolated
		{seq(3), 0.5, 2},
	} {
		if got := NearestRank(c.xs, c.q); got != c.want {
			t.Errorf("NearestRank(%d values, %v) = %v, want %v", len(c.xs), c.q, got, c.want)
		}
	}
}

// runCPU finalizes run r: each worker's stream has one snapshot per entry
// of its pcts (a negative entry has no CPU reading), the last one final.
// drain adds a final drain-only snapshot (nothing released) at drainPct.
func runCPU(t *testing.T, drain *float64, pcts map[string][]float64) (*float64, int64) {
	t.Helper()
	h := newHarness(t)
	var workers []string
	for w := range pcts {
		workers = append(workers, w)
	}
	h.st.addRun("r", runstate.Stopping, workers...)
	for w, ps := range pcts {
		var seq uint64
		for i, p := range ps {
			s := withCPU(snap("r", w, seq, 100), p)
			if drain == nil && i == len(ps)-1 {
				s = final(s)
			}
			h.ingest(s)
			seq++
		}
		if drain != nil {
			h.ingest(final(withCPU(snap("r", w, seq), *drain)))
		}
	}
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatalf("not finalized: %+v", rep)
	}
	res, _ := h.st.result("r")
	return res.CPUP95Pct, res.CPUSamples
}

func repeat(v float64, n int) []float64 {
	xs := make([]float64, n)
	for i := range xs {
		xs[i] = v
	}
	return xs
}

func near(t *testing.T, got *float64, want float64) {
	t.Helper()
	if got == nil {
		t.Fatalf("CPU p95 unmeasured, want %v", want)
	}
	if math.Abs(*got-want) > 1e-6 {
		t.Errorf("CPU p95 = %v, want %v", *got, want)
	}
}

// The run's figure is the highest per-worker p95: never an average across
// workers, and a single hot second in twenty is the top 5% a p95 excludes,
// while two are not.
func TestCPUP95IsHighestPerWorkerP95(t *testing.T) {
	oneSpike := append(repeat(50, 19), 90)
	twoSpikes := append(repeat(50, 18), 90, 90)

	p, n := runCPU(t, nil, map[string][]float64{"w1": repeat(20, 20), "w2": oneSpike})
	near(t, p, 50)
	if n != 40 {
		t.Errorf("cpu_samples = %d, want 40", n)
	}
	p, _ = runCPU(t, nil, map[string][]float64{"w1": repeat(20, 20), "w2": twoSpikes})
	near(t, p, 90)
}

// Drain-only seconds release nothing and are left out, whatever their CPU.
func TestCPUP95IgnoresSnapshotsThatReleasedNothing(t *testing.T) {
	for _, drain := range []float64{0, 99, -1} {
		p, n := runCPU(t, &drain, map[string][]float64{"w1": repeat(40, 5)})
		near(t, p, 40)
		if n != 5 {
			t.Errorf("drain at %v: cpu_samples = %d, want 5", drain, n)
		}
	}
}

func TestCPUP95UnmeasuredWhenAReleasingSnapshotHasNoReading(t *testing.T) {
	p, n := runCPU(t, nil, map[string][]float64{"w1": repeat(10, 5), "w2": {30, 30, -1, 30, 30}})
	if p != nil || n != 0 {
		t.Errorf("CPU p95 = %v from %d samples, want unmeasured", p, n)
	}
}

// A member none of whose stream is stored (finalization forced) leaves the
// signal unmeasured: the others' maximum could understate the run.
func TestCPUP95UnmeasuredWhenAMemberHasNoSnapshots(t *testing.T) {
	h := newHarness(t)
	h.st.addRun("r", runstate.Stopping, "w1", "w2")
	h.ingest(withCPU(snap("r", "w1", 0, 100), 10), final(withCPU(snap("r", "w1", 1, 100), 10)))
	h.st.requestFinalize("r")
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatal("not finalized")
	}
	if res, _ := h.st.result("r"); res.CPUP95Pct != nil {
		t.Errorf("CPU p95 = %v with w2's stream missing, want unmeasured", *res.CPUP95Pct)
	}
}

func TestCPUP95UnmeasuredWhenNothingWasReleased(t *testing.T) {
	h := newHarness(t)
	h.st.addRun("r", runstate.Stopping, "w1")
	h.ingest(final(snap("r", "w1", 0))) // stopped before START
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatal("not finalized")
	}
	if res, _ := h.st.result("r"); res.CPUP95Pct != nil || res.CPUSamples != 0 {
		t.Errorf("CPU p95 = %v from %d samples, want unmeasured", res.CPUP95Pct, res.CPUSamples)
	}
}

// A different CPU reading under a stored seq is a reused seq, not a
// redelivery.
func TestRedeliveryWithDifferentCPUIsRejected(t *testing.T) {
	h := newHarness(t)
	h.st.addRun("r", runstate.Running, "w1")
	h.ingest(withCPU(snap("r", "w1", 0, 100), 30))
	if got := handle(t, h.in, rec(t, withCPU(snap("r", "w1", 0, 100), 30), 10)); got != Duplicate {
		t.Errorf("same CPU: %v, want duplicate", got)
	}
	s := withCPU(snap("r", "w1", 0, 100), 31)
	if got := handle(t, h.in, rec(t, s, 11)); got != Rejected {
		t.Errorf("different CPU: %v, want rejected", got)
	}
	s = snap("r", "w1", 0, 100)
	s.GOMAXPROCS = 4
	if got := handle(t, h.in, rec(t, s, 12)); got != Rejected {
		t.Errorf("different gomaxprocs: %v, want rejected", got)
	}
}

// The result records each releasing worker's own p95, whose maximum is the
// run's figure, so the verdict can judge each against its own bounds.
func TestCPUP95ByWorkerIsRecorded(t *testing.T) {
	h := newHarness(t)
	h.st.addRun("r", runstate.Stopping, "w1", "w2", "w3")
	h.ingest(withCPU(snap("r", "w1", 0, 100), 20), final(withCPU(snap("r", "w1", 1, 100), 20)))
	h.ingest(withCPU(snap("r", "w2", 0, 100), 60), final(withCPU(snap("r", "w2", 1, 100), 60)))
	// w3 released nothing: it has no p95 to judge.
	h.ingest(withCPU(snap("r", "w3", 0), 5), final(withCPU(snap("r", "w3", 1), 5)))
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatalf("not finalized: %+v", rep)
	}
	res, _ := h.st.result("r")
	near(t, res.CPUP95Pct, 60)
	if len(res.CPUP95ByWorker) != 2 || res.CPUP95ByWorker["w1"] != 20 || res.CPUP95ByWorker["w2"] != 60 {
		t.Errorf("per-worker CPU p95 = %v, want w1 20 and w2 60", res.CPUP95ByWorker)
	}
}

func TestCPUP95ByWorkerIsNilWhenUnmeasured(t *testing.T) {
	h := newHarness(t)
	h.st.addRun("r", runstate.Stopping, "w1", "w2")
	h.ingest(withCPU(snap("r", "w1", 0, 100), 10), final(withCPU(snap("r", "w1", 1, 100), 10)))
	h.ingest(withCPU(snap("r", "w2", 0, 100), -1), final(withCPU(snap("r", "w2", 1, 100), 30)))
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatalf("not finalized: %+v", rep)
	}
	if res, _ := h.st.result("r"); res.CPUP95Pct != nil || res.CPUP95ByWorker != nil {
		t.Errorf("CPU p95 %v, per worker %v, want both unmeasured", res.CPUP95Pct, res.CPUP95ByWorker)
	}
}
