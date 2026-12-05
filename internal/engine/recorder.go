package engine

import (
	"math"
	"math/big"
	"sync"
	"sync/atomic"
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
	// ExpectedMReq is the number of releases the schedule called for during
	// DispatchWindow, in thousandths of a request: the integral of the
	// schedule's rate over the window (design.md §4.2, §4.3). After the
	// schedule's end, while the dispatcher is still releasing overdue
	// requests, the last segment's rate continues. Intended ÷
	// (ExpectedMReq/1000) is the achieved fraction of the target rate, and
	// stays correct when the rate changes mid-run. The integral is taken
	// cumulatively from t0, so the intervals' values sum exactly to the
	// run's.
	ExpectedMReq int64
	// TargetMRate is the rate of the last segment the schedule held when the
	// interval closed, in milli-requests per second, including a segment
	// that starts later: the most recent rate the engine accepted. In a
	// total, the last interval's.
	TargetMRate int64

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
	iv.ExpectedMReq += o.ExpectedMReq
	if o.TargetMRate != 0 {
		iv.TargetMRate = o.TargetMRate
	}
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

	// segs is the schedule: segment 0 starts at t0, each later one at its
	// rate change. It is replaced, never modified, so the dispatcher reads
	// it without a lock; only the engine's segMu holder writes it.
	segs atomic.Pointer[[]Schedule]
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

// start opens the first interval at t0 with the schedule segs, whose first
// segment starts at t0. Nothing is recorded before start.
func (r *recorder) start(t0 time.Time, segs []Schedule) {
	r.rotateMu.Lock()
	defer r.rotateMu.Unlock()
	r.t0, r.last, r.open = t0, t0, true
	r.segs.Store(&segs)
}

// schedule returns the current segments, nil before start.
func (r *recorder) schedule() []Schedule {
	if p := r.segs.Load(); p != nil {
		return *p
	}
	return nil
}

// addSegment appends a segment. Callers serialise it (Engine.segMu) and
// check that it starts after the last one and in the future.
func (r *recorder) addSegment(seg Schedule) {
	old := r.schedule()
	segs := append(append(make([]Schedule, 0, len(old)+1), old...), seg)
	r.segs.Store(&segs)
}

// expectedMReqLocked is the integral of the schedule's rate over
// [t0, x), in milli-requests, rounded to the nearest. The last segment is
// open-ended.
func (r *recorder) expectedMReqLocked(x time.Time) int64 {
	segs := r.schedule()
	sum := new(big.Int)
	for k, seg := range segs {
		lo, hi := seg.t0, x
		if k+1 < len(segs) && segs[k+1].t0.Before(hi) {
			hi = segs[k+1].t0
		}
		if lo.Before(r.t0) {
			lo = r.t0
		}
		if !hi.After(lo) {
			continue
		}
		// mrate is in milli-requests per second; the span in ns.
		term := new(big.Int).SetUint64(seg.mrate)
		sum.Add(sum, term.Mul(term, big.NewInt(int64(hi.Sub(lo)))))
	}
	q, m := sum.QuoRem(sum, big.NewInt(1e9), new(big.Int))
	if m.Cmp(big.NewInt(5e8)) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if !q.IsInt64() {
		return math.MaxInt64
	}
	return q.Int64()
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
	from, to = r.clipLocked(from, to)
	return to.Sub(from)
}

// clipLocked clips [from, to) to the dispatch window. An empty overlap
// comes back as from == to.
func (r *recorder) clipLocked(from, to time.Time) (time.Time, time.Time) {
	if !r.dispatchEnd.IsZero() && r.dispatchEnd.Before(to) {
		to = r.dispatchEnd
	}
	if from.Before(r.t0) {
		from = r.t0
	}
	if !to.After(from) {
		return from, from
	}
	return from, to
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
	// now is read before rotateMu is taken, so a rotation that read the
	// clock first can still get the lock last. Never let an interval end
	// before it starts: the late one becomes empty instead.
	if now.Before(r.last) {
		now = r.last
	}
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
	// After the merges: shards never carry a dispatch window or a rate.
	from, to := r.clipLocked(out.Start, out.End)
	out.DispatchWindow = to.Sub(from)
	if out.DispatchWindow > 0 {
		out.ExpectedMReq = r.expectedMReqLocked(to) - r.expectedMReqLocked(from)
	}
	if segs := r.schedule(); len(segs) > 0 {
		out.TargetMRate = int64(segs[len(segs)-1].mrate) //nolint:gosec // G115: scaleRate bounds mrate to 1e15
	}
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
