package aggregator

import (
	"math"
	"sort"
	"time"

	"github.com/loadforge/loadforge/internal/procstat"
	"github.com/loadforge/loadforge/internal/store"
)

// cpuQuantile is the per-worker quantile of CPU percent the verdict judges
// (design.md §5: "Worker CPU p95").
const cpuQuantile = 0.95

// CPUStats collects the CPU readings of a run's snapshots, per worker, for
// the run's worker CPU p95 (design.md §4.5).
//
// Only snapshots that released requests count: a drain-only second has
// little CPU, and counting it would pull the p95 down and flatter the
// generator. A worker that released requests in a snapshot without a CPU
// reading leaves the signal unmeasured, as does a member none of whose
// stream is stored: taking the maximum over only the workers that did
// report could understate it.
type CPUStats struct {
	samples  map[string][]float64
	released map[string]bool // released requests in at least one snapshot
	missing  map[string]bool // released requests in a snapshot without a reading
}

func NewCPUStats() *CPUStats {
	return &CPUStats{samples: map[string][]float64{}, released: map[string]bool{}, missing: map[string]bool{}}
}

// Add records one snapshot inside its worker's stream.
func (c *CPUStats) Add(r store.SnapshotRow) {
	if r.Intended <= 0 {
		return
	}
	c.released[r.WorkerID] = true
	p, ok := procstat.Percent(time.Duration(r.CPU.NS), time.Duration(r.CPU.WindowNS), r.CPU.GOMAXPROCS)
	if !ok {
		c.missing[r.WorkerID] = true
		return
	}
	c.samples[r.WorkerID] = append(c.samples[r.WorkerID], p)
}

// P95 returns the highest per-worker p95 over members, each releasing
// member's own p95 (so the verdict can judge each worker against its own
// calibrated bounds, design.md §5), the number of samples they were read
// from, and why it is unmeasured if it is (p95 and byWorker nil).
func (c *CPUStats) P95(members []string, stored map[string]int64) (p95 *float64, byWorker map[string]float64, samples int64, why string) {
	var (
		worst float64
		any   bool
	)
	byWorker = map[string]float64{}
	for _, w := range members {
		switch {
		case c.missing[w]:
			return nil, nil, 0, "worker " + w + " released requests in a snapshot without a CPU reading"
		case stored[w] == 0:
			return nil, nil, 0, "no snapshot from worker " + w + " is stored"
		case !c.released[w]:
			continue // released nothing: no CPU to judge
		}
		v := NearestRank(c.samples[w], cpuQuantile)
		byWorker[w] = v
		samples += int64(len(c.samples[w]))
		if !any || v > worst {
			worst, any = v, true
		}
	}
	if !any {
		return nil, nil, 0, "no worker released requests"
	}
	return &worst, byWorker, samples, ""
}

// NearestRank is the q-quantile of xs by the nearest-rank method: the
// smallest value with at least q of the values at or below it. It is
// always one of the values, never interpolated. xs is sorted in place and
// must not be empty.
func NearestRank(xs []float64, q float64) float64 {
	sort.Float64s(xs)
	i := int(math.Ceil(q*float64(len(xs)))) - 1
	return xs[min(max(i, 0), len(xs)-1)]
}
