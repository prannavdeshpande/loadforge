package aggregator

import (
	"fmt"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/loadforge/loadforge/internal/engine"
	"github.com/loadforge/loadforge/internal/store"
	"github.com/loadforge/loadforge/internal/transport"
)

// lagQuantile is the dispatch-lag percentile the verdict judges (design.md
// §5: "Dispatch lag p99"), the same one Merged.Percentiles reads.
const lagQuantile = 99

// LagStats merges each worker's dispatch-lag histograms over its stream,
// so the verdict can judge every worker's own p99 against its own bounds
// (design.md §4.5, §5). Percentiles are read from the merged histogram of
// each worker, never averaged across snapshots.
type LagStats struct {
	byWorker map[string]*hdrhistogram.Histogram
}

func NewLagStats() *LagStats { return &LagStats{byWorker: map[string]*hdrhistogram.Histogram{}} }

// Add merges one snapshot's lag histogram into its worker's.
func (l *LagStats) Add(r store.SnapshotRow) error {
	h, err := transport.DecodeHistogram(r.Hists.Lag)
	if err != nil {
		return fmt.Errorf("aggregator: snapshot %s/%s/%d: lag: %w", r.RunID, r.WorkerID, r.Seq, err)
	}
	if h.TotalCount() == 0 {
		return nil
	}
	dst := l.byWorker[r.WorkerID]
	if dst == nil {
		dst = engine.NewHistogram()
		l.byWorker[r.WorkerID] = dst
	}
	if dropped := dst.Merge(h); dropped != 0 {
		return fmt.Errorf("aggregator: merging %s's lag lost %d values", r.WorkerID, dropped)
	}
	return nil
}

// P99 is each worker's own dispatch-lag p99, in microseconds, for the
// workers that released requests; nil if none did.
func (l *LagStats) P99() map[string]int64 {
	if len(l.byWorker) == 0 {
		return nil
	}
	out := make(map[string]int64, len(l.byWorker))
	for w, h := range l.byWorker {
		out[w] = h.ValueAtQuantile(lagQuantile)
	}
	return out
}
