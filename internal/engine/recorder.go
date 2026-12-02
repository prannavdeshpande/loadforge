package engine

import (
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

// Interval is everything recorded between two rotations, or over a whole run
// when returned by Engine.Run. All histograms are in microseconds.
//
// Once every executor has finished, the counts satisfy
// OK + Errors + Timeouts + Dropped + Unfinished == Intended.
type Interval struct {
	Start, End time.Time

	// Latency is completion time − intended send time, for every completed
	// request whatever its outcome (ok, error or timeout).
	Latency *hdrhistogram.Histogram
	// SendDelay is execution start − intended send time: dispatch lag plus
	// time spent queued behind the in-flight cap.
	SendDelay *hdrhistogram.Histogram
	// DispatchLag is release by the dispatcher − intended send time. It
	// measures only the scheduler's own health.
	DispatchLag *hdrhistogram.Histogram

	// DispatchWindow is the part of the interval during which the
	// dispatcher was keeping to its schedule: from t0 until the end of the
	// schedule, or until its last overdue release if it was behind then.
	// Time before t0 and the drain after the dispatcher has finished are
	// excluded, so Intended ÷ (rate × DispatchWindow) is the achieved
	// fraction of the target rate (design.md §4.3, §5). It is measured on
	// the monotonic clock and never exceeds End − Start.
	DispatchWindow time.Duration

	Intended   int64 // released by the dispatcher
	OK         int64
	Errors     int64
	Timeouts   int64
	Dropped    int64 // generator_dropped: the local queue was full
	Unfinished int64 // queued or in flight when the run was cut off
	Clamped    int64 // values above the histogram range, recorded as 60s
}

func newInterval() *Interval {
	return &Interval{Latency: NewHistogram(), SendDelay: NewHistogram(), DispatchLag: NewHistogram()}
}

// merge adds o into iv. Histograms that are nil in o are skipped.
func (iv *Interval) merge(o *Interval) {
	for _, p := range [][2]*hdrhistogram.Histogram{
		{iv.Latency, o.Latency}, {iv.SendDelay, o.SendDelay}, {iv.DispatchLag, o.DispatchLag},
	} {
		if p[1] != nil {
			p[0].Merge(p[1]) // same range on both sides, so nothing is dropped
		}
	}
	iv.DispatchWindow += o.DispatchWindow
	iv.Intended += o.Intended
	iv.OK += o.OK
	iv.Errors += o.Errors
	iv.Timeouts += o.Timeouts
	iv.Dropped += o.Dropped
	iv.Unfinished += o.Unfinished
	iv.Clamped += o.Clamped
}

func (iv *Interval) reset() {
	for _, h := range []*hdrhistogram.Histogram{iv.Latency, iv.SendDelay, iv.DispatchLag} {
		if h != nil {
			h.Reset()
		}
	}
	*iv = Interval{Latency: iv.Latency, SendDelay: iv.SendDelay, DispatchLag: iv.DispatchLag}
}

// shard is double-buffered: writers record into cur under mu, and rotation
// swaps cur with spare, so the lock is held only for the swap. mu is
// uncontended except for executors sharing a shard and the once-per-interval
// swap.
type shard struct {
	mu         sync.Mutex
	cur, spare *Interval
}

func newShard(mk func() *Interval) *shard {
	return &shard{cur: mk(), spare: mk()}
}

// recorder holds one shard for the dispatcher and a set of shards shared by
// the executors.
type recorder struct {
	dispatch *shard
	exec     []*shard

	rotateMu sync.Mutex
	open     bool // between start and finish
	t0       time.Time
	last     time.Time
	total    *Interval
	// dispatchEnd is when the dispatch window closed; zero while the
	// dispatcher is still running.
	dispatchEnd time.Time
}

func newRecorder(execShards int) *recorder {
	r := &recorder{
		dispatch: newShard(func() *Interval { return &Interval{DispatchLag: NewHistogram()} }),
		total:    newInterval(),
	}
	for range execShards {
		r.exec = append(r.exec, newShard(func() *Interval {
			return &Interval{Latency: NewHistogram(), SendDelay: NewHistogram()}
		}))
	}
	return r
}

// start opens the first interval at t0. Nothing is recorded before start.
func (r *recorder) start(t0 time.Time) {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	r.t0, r.last, r.open = t0, t0, true
}

// endDispatch closes the dispatch window at end. Rotations after it count
// no dispatch time past end.
func (r *recorder) endDispatch(end time.Time) {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	r.dispatchEnd = end
}

// dispatchWindowLocked is the overlap of [from, to) with the dispatch
// window [t0, dispatchEnd), dispatchEnd being open-ended while the
// dispatcher runs.
func (r *recorder) dispatchWindowLocked(from, to time.Time) time.Duration {
	if !r.dispatchEnd.IsZero() && r.dispatchEnd.Before(to) {
		to = r.dispatchEnd
	}
	if from.Before(r.t0) {
		from = r.t0
	}
	if !to.After(from) {
		return 0
	}
	return to.Sub(from)
}

// rotate closes the current interval at now and returns it. Every value
// recorded before the swap of a shard lands in exactly one interval. ok is
// false outside start..finish.
func (r *recorder) rotate(now time.Time) (iv Interval, ok bool) {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	if !r.open {
		return Interval{}, false
	}
	return r.rotateLocked(now), true
}

// finish closes the last interval at now and returns it. Later rotations
// report nothing.
func (r *recorder) finish(now time.Time) Interval {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	iv := r.rotateLocked(now)
	r.open = false
	return iv
}

func (r *recorder) rotateLocked(now time.Time) Interval {
	out := newInterval()
	out.Start, out.End = r.last, now
	r.last = now
	for _, s := range append([]*shard{r.dispatch}, r.exec...) {
		s.mu.Lock()
		s.cur, s.spare = s.spare, s.cur
		s.mu.Unlock()
		// Only the rotator touches spare, and rotations are serialised.
		out.merge(s.spare)
		s.spare.reset()
	}
	// After the merges: shards never carry a dispatch window.
	out.DispatchWindow = r.dispatchWindowLocked(out.Start, out.End)
	r.total.merge(out)
	return *out
}

// totals returns a copy of everything rotated so far.
func (r *recorder) totals() Interval {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	out := newInterval()
	out.merge(r.total)
	return *out
}
