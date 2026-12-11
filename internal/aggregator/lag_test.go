package aggregator

import (
	"testing"

	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/transport"
)

// lagSnap is a snapshot of seq for worker w releasing one request per lag
// given, each completing in 100µs.
func lagSnap(w string, seq uint64, lagsUS ...int64) *transport.Snapshot {
	lat := make([]int64, len(lagsUS))
	for i := range lat {
		lat[i] = 100
	}
	s := snap("r", w, seq, lat...)
	s.DispatchLag = hist(lagsUS...)
	return s
}

func lags(v int64, n int) []int64 {
	xs := make([]int64, n)
	for i := range xs {
		xs[i] = v
	}
	return xs
}

// finalizeLag finalizes run r from each worker's snapshots, the last of each
// stream final, and returns the result.
func finalizeLag(t *testing.T, streams map[string][][]int64) (merged int64, byWorker map[string]int64) {
	t.Helper()
	h := newHarness(t)
	var workers []string
	for w := range streams {
		workers = append(workers, w)
	}
	h.st.addRun("r", runstate.Stopping, workers...)
	for w, ss := range streams {
		var seq uint64
		for i, l := range ss {
			s := lagSnap(w, seq, l...)
			if i == len(ss)-1 {
				s = final(s)
			}
			h.ingest(s)
			seq++
		}
	}
	if rep := h.tick(); len(rep.Finalized) != 1 {
		t.Fatalf("not finalized: %+v", rep)
	}
	res, _ := h.st.result("r")
	return res.LagP99, res.LagP99ByWorker
}

// Each worker's p99 is read from its own lag histogram merged over its
// whole stream, so one slow worker shows even when the merged p99 hides it.
func TestPerWorkerLagP99(t *testing.T) {
	slow := append(lags(5, 90), lags(4000, 10)...) // 10% at 4ms: p99 = 4ms
	merged, by := finalizeLag(t, map[string][][]int64{
		"w1": {lags(5, 200), lags(5, 200)},
		"w2": {lags(5, 200), lags(5, 200)},
		"w3": {lags(5, 100), slow},
	})
	if by["w1"] != 5 || by["w2"] != 5 || by["w3"] < 4000 || by["w3"] > 4004 {
		t.Errorf("per-worker p99 %v", by)
	}
	if merged > 5 {
		t.Errorf("merged p99 %dµs: the fixture should hide w3 (10 of 1000 releases)", merged)
	}
}

// The merged p99 can exceed every worker's: each quantile's rank is rounded
// to the nearest count, so two streams of 160 are read at rank 158 and the
// merged 320 at rank 317. Nothing may assume the merged value lies between
// the per-worker ones (design.md §5).
func TestMergedLagP99CanExceedEveryWorker(t *testing.T) {
	stream := append(lags(5, 158), lags(3000, 2)...)
	merged, by := finalizeLag(t, map[string][][]int64{"w1": {stream}, "w2": {stream}})
	if by["w1"] != 5 || by["w2"] != 5 {
		t.Errorf("per-worker p99 %v, want 5µs each", by)
	}
	if merged < 3000 {
		t.Errorf("merged p99 %dµs, want the 3ms bucket", merged)
	}
}

// A worker that released nothing has no p99, and a run that released
// nothing has none at all.
func TestLagP99OnlyForWorkersThatReleased(t *testing.T) {
	_, by := finalizeLag(t, map[string][][]int64{"w1": {lags(7, 50)}, "w2": {nil}})
	if len(by) != 1 || by["w1"] != 7 {
		t.Errorf("per-worker p99 %v, want only w1", by)
	}
	if _, by := finalizeLag(t, map[string][][]int64{"w1": {nil}}); by != nil {
		t.Errorf("nothing released: per-worker p99 %v", by)
	}
}
