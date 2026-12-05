package engine

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Doer executes one request. It must return promptly once ctx is done.
// A nil error is counted as OK; the engine decides whether a failure was a
// timeout from the state of ctx.
type Doer interface {
	Do(ctx context.Context) error
}

// Config describes one open-loop run.
type Config struct {
	Rate     float64       // requests per second, resolution 0.001
	Duration time.Duration // requests with t_i in [t0, t0+Duration) are sent

	MaxInFlight int // executors, i.e. the concurrency cap
	QueueDepth  int // requests that may wait behind the cap before generator_dropped

	RequestTimeout time.Duration // per request, measured from execution start
	DrainTimeout   time.Duration // after the last release; must be ≥ RequestTimeout

	// Sleeper is how the dispatcher waits for each intended send time. Nil
	// means SleepUntil. It exists so tests can make the dispatcher fall
	// behind its schedule; production code leaves it nil.
	Sleeper Sleeper
}

// Sleeper blocks until t or until ctx is done, returning ctx's error in the
// latter case (see SleepUntil).
type Sleeper func(ctx context.Context, t time.Time) error

// Validate reports whether New would accept c.
func (c Config) Validate() error {
	switch {
	case c.Duration <= 0:
		return errors.New("engine: Duration must be positive")
	case c.MaxInFlight <= 0:
		return errors.New("engine: MaxInFlight must be positive")
	case c.QueueDepth < 0:
		return errors.New("engine: QueueDepth must not be negative")
	case c.RequestTimeout <= 0:
		return errors.New("engine: RequestTimeout must be positive")
	case c.DrainTimeout < c.RequestTimeout:
		return fmt.Errorf("engine: DrainTimeout (%v) must be at least RequestTimeout (%v)", c.DrainTimeout, c.RequestTimeout)
	}
	_, err := scaleRate(c.Rate)
	return err
}

// Engine is an open-loop load generator. The dispatcher releases request i at
// its intended time t_i whether or not earlier requests have finished, and
// latency is always measured from t_i (design.md §4).
type Engine struct {
	cfg     Config
	doer    Doer
	rec     *recorder
	started atomic.Bool

	stopOnce sync.Once
	stopCh   chan struct{}
	stopAt   time.Time // written before stopCh is closed

	// Rate changes (design.md §4.2). segMu serialises SetRate, Run's start
	// and Stop's closing of the schedule; the dispatcher reads the segments
	// lock-free through rec.segs. rateCh wakes a sleeping dispatcher when a
	// segment is added.
	segMu   sync.Mutex
	t0      time.Time  // zero until Run starts
	pending []Schedule // segments accepted before Run started
	closed  bool       // stopped: no further segments
	rateCh  chan struct{}

	// sleepUntil blocks until t or until ctx is done: Config.Sleeper, or
	// SleepUntil. Tests in this package also replace it directly.
	sleepUntil Sleeper
}

type job struct {
	intended time.Time
}

// Result is what Run returns.
type Result struct {
	// Total covers the whole run, including every interval already returned
	// by Rotate.
	Total Interval
	// Final is the last interval: from the last Rotate (or t0) to the end of
	// the run. It is never returned by Rotate, so a caller publishing
	// intervals must publish Final too or lose the end of the run.
	Final Interval
}

// New returns an engine for cfg. An Engine runs once.
func New(cfg Config, d Doer) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if d == nil {
		return nil, errors.New("engine: nil Doer")
	}
	sleep := cfg.Sleeper
	if sleep == nil {
		sleep = SleepUntil
	}
	return &Engine{
		cfg:        cfg,
		doer:       d,
		rec:        newRecorder(min(cfg.MaxInFlight, runtime.GOMAXPROCS(0))),
		stopCh:     make(chan struct{}),
		rateCh:     make(chan struct{}, 1),
		sleepUntil: sleep,
	}, nil
}

// Rotate closes the current recording interval and returns it. It is safe to
// call concurrently with Run, which is how per-second snapshots are taken.
// The first interval starts at t0; callers should rotate at t0 + k·period.
//
// ok is false before Run has started and once Run has taken the final
// interval: there is nothing to report, and the caller must not publish an
// interval after Result.Final.
func (e *Engine) Rotate() (iv Interval, ok bool) {
	return e.rec.rotate(time.Now())
}

// Stop ends the run gracefully: the dispatcher releases every request
// intended before the moment of the call, including any it is behind on,
// then stops, and in-flight and queued requests drain up to DrainTimeout.
// Run then returns a nil error. Stop may be called at any time and more than
// once; before Run it makes Run release nothing.
func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.segMu.Lock()
		e.closed = true
		e.segMu.Unlock()
		e.stopAt = time.Now()
		close(e.stopCh)
	})
}

// MilliRate is rate in the schedule's resolution, milli-requests per
// second: the unit of Interval.TargetMRate.
func MilliRate(rate float64) (int64, error) {
	m, err := scaleRate(rate)
	return int64(m), err //nolint:gosec // G115: scaleRate bounds m to 1e15
}

// SetRate changes the schedule's rate from at onwards: requests intended
// before at keep their times, and from at the schedule restarts as
// t = at + j/rate (design.md §4.2). at must be derived from time.Now, lie in
// the future, and come after any earlier change. Once Run has started it
// must also lie within (t0, t0+Duration); a change accepted before Run is
// checked against t0 when Run starts. A stopped engine accepts no change.
//
// Because at is in the future, no request intended at or after it can have
// been released yet, so no intended time that is already fixed ever moves.
func (e *Engine) SetRate(rate float64, at time.Time) error {
	mrate, err := scaleRate(rate)
	if err != nil {
		return err
	}
	e.segMu.Lock()
	defer e.segMu.Unlock()
	if e.closed {
		return errors.New("engine: stopped")
	}
	if !at.After(time.Now()) {
		return fmt.Errorf("engine: rate change at %v is not in the future", at)
	}
	seg := Schedule{t0: at, mrate: mrate}
	if e.t0.IsZero() {
		if n := len(e.pending); n > 0 && !at.After(e.pending[n-1].t0) {
			return errors.New("engine: rate change is not after the previous one")
		}
		e.pending = append(e.pending, seg)
		return nil
	}
	if err := e.checkSegmentLocked(e.rec.schedule(), seg); err != nil {
		return err
	}
	e.rec.addSegment(seg)
	select {
	case e.rateCh <- struct{}{}:
	default:
	}
	return nil
}

// checkSegmentLocked reports whether seg may follow segs in a run that
// started at e.t0.
func (e *Engine) checkSegmentLocked(segs []Schedule, seg Schedule) error {
	switch {
	case !seg.t0.After(e.t0):
		return fmt.Errorf("engine: rate change at t0%+v is not after t0", seg.t0.Sub(e.t0))
	case !seg.t0.Before(e.t0.Add(e.cfg.Duration)):
		return fmt.Errorf("engine: rate change at t0+%v is not before the end of the run (%v)", seg.t0.Sub(e.t0), e.cfg.Duration)
	case !seg.t0.After(segs[len(segs)-1].t0):
		return errors.New("engine: rate change is not after the previous one")
	}
	return nil
}

// Run generates load starting at t0 and returns the totals for the whole
// run and its final interval. t0 must be derived from time.Now so that all
// timing uses the monotonic clock.
//
// Cancelling ctx aborts the run: dispatching stops, in-flight requests are
// cancelled and counted as Unfinished, and ctx's error is returned with the
// result.
func (e *Engine) Run(ctx context.Context, t0 time.Time) (Result, error) {
	if !e.started.CompareAndSwap(false, true) {
		return Result{}, errors.New("engine: Run called more than once")
	}
	first := Schedule{t0: t0}
	first.mrate, _ = scaleRate(e.cfg.Rate) // validated in New
	e.segMu.Lock()
	e.t0 = t0
	segs := []Schedule{first}
	for _, seg := range e.pending {
		if err := e.checkSegmentLocked(segs, seg); err != nil {
			e.segMu.Unlock()
			return Result{}, err
		}
		segs = append(segs, seg)
	}
	e.pending = nil
	e.rec.start(t0, segs)
	e.segMu.Unlock()

	// execCtx outlives dispatching so in-flight requests can drain. It ends
	// when ctx is cancelled or the drain deadline passes.
	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()

	queue := make(chan job, e.cfg.QueueDepth)
	var wg sync.WaitGroup
	for k := range e.cfg.MaxInFlight {
		wg.Add(1)
		go func(s *shard) {
			defer wg.Done()
			e.execute(execCtx, queue, s)
		}(e.rec.exec[k%len(e.rec.exec)])
	}

	schedEnd, err := e.dispatch(ctx, t0.Add(e.cfg.Duration), queue)
	close(queue)
	// The dispatch window ends at the end of the schedule, or later if the
	// dispatcher was still releasing overdue requests then. The drain that
	// follows is not part of it (design.md §4.3).
	dispatchEnd := time.Now()
	if err == nil && dispatchEnd.Before(schedEnd) {
		dispatchEnd = schedEnd
	}
	e.rec.endDispatch(dispatchEnd)

	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()
	if err == nil {
		timer := time.NewTimer(e.cfg.DrainTimeout)
		select {
		case <-drained:
		case <-timer.C:
			cancelExec()
			<-drained
		}
		timer.Stop()
	} else {
		cancelExec()
		<-drained
	}

	end := time.Now()
	if end.Before(t0) {
		// Stopped or aborted before the start barrier: an empty run.
		end = t0
	}
	final := e.rec.finish(end)
	total := e.rec.totals()
	total.Start, total.End = t0, final.End // final.End ≥ end if a rotation got there first
	return Result{Total: total, Final: final}, err
}

// dispatch releases each request at its intended time. It never waits on a
// response: hand-off to the executors is a non-blocking send. If it falls
// behind, overdue requests are released immediately one after another and
// each records its lag; none is skipped.
//
// Stop moves end forward to the moment Stop was called. Requests intended
// before then are still released, so a dispatcher that is behind when Stop
// arrives still reports its lag instead of hiding it.
//
// It returns the end of the schedule it kept to: end, or the moment of Stop
// if that came first.
//
// The schedule is a list of segments (SetRate): request j of segment k is
// intended at start_k + j/rate_k, and segment k ends where segment k+1
// starts. Slots of segment k at or after that point are never released.
func (e *Engine) dispatch(ctx context.Context, end time.Time, queue chan<- job) (time.Time, error) {
	// sleepCtx also ends on Stop and on a rate change, so that a long sleep
	// wakes up. After a rate change a new one is made; after Stop no wake-up
	// is needed any more.
	newSleep := func() (context.Context, context.CancelFunc) {
		sc, cancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-e.stopCh:
				cancel()
			case <-e.rateCh:
				cancel()
			case <-sc.Done():
			}
		}()
		return sc, cancel
	}
	sleepCtx, cancelSleep := newSleep() //nolint:contextcheck // newSleep derives it from ctx
	defer func() { cancelSleep() }()

	d := e.rec.dispatch
	k, j := 0, uint64(0)
	for {
		segs := e.rec.schedule()
		intended := segs[k].At(j)
		if k+1 < len(segs) && !intended.Before(segs[k+1].t0) {
			k, j = k+1, 0 // the next segment takes over from its start
			continue
		}
		if !intended.Before(end) {
			return end, nil
		}
		if err := ctx.Err(); err != nil {
			return end, err
		}
		if err := e.sleepUntil(sleepCtx, intended); err != nil {
			if err := ctx.Err(); err != nil {
				return end, err
			}
			select {
			case <-e.stopCh:
			default:
				// A rate change: look at the segments again.
				cancelSleep()
				sleepCtx, cancelSleep = newSleep()
				continue
			}
			// Stopped. stopCh is closed, so stopAt is visible.
			if e.stopAt.Before(end) {
				end = e.stopAt
			}
			cancelSleep()
			sleepCtx, cancelSleep = ctx, func() {}
			if segs = e.rec.schedule(); k+1 < len(segs) && !intended.Before(segs[k+1].t0) {
				continue // a segment that began before the stop takes over
			}
			if !intended.Before(end) {
				return end, nil
			}
			// Intended before the stop, so it is due now: release it.
		}
		j++
		lag := time.Since(intended)

		dropped := false
		select {
		case queue <- job{intended: intended}:
		default:
			dropped = true
		}

		d.mu.Lock()
		c := d.cur
		c.Intended++
		if dropped {
			c.Dropped++
		}
		if record(c.DispatchLag, lag) {
			c.Clamped++
		}
		d.mu.Unlock()
	}
}

// execute runs queued requests until the queue is closed and empty.
func (e *Engine) execute(ctx context.Context, queue <-chan job, s *shard) {
	for j := range queue {
		if ctx.Err() != nil {
			s.mu.Lock()
			s.cur.Unfinished++
			s.mu.Unlock()
			continue
		}

		start := time.Now()
		reqCtx, cancel := context.WithTimeout(ctx, e.cfg.RequestTimeout)
		err := e.doer.Do(reqCtx)
		done := time.Now()
		timedOut := errors.Is(reqCtx.Err(), context.DeadlineExceeded)
		cancel()

		s.mu.Lock()
		c := s.cur
		if err != nil && ctx.Err() != nil {
			// Cut off by abort or drain deadline: it never completed.
			c.Unfinished++
		} else {
			if record(c.Latency, done.Sub(j.intended)) {
				c.Clamped++
			}
			if record(c.SendDelay, start.Sub(j.intended)) {
				c.Clamped++
			}
			switch {
			case err == nil:
				c.OK++
			case timedOut:
				c.Timeouts++
			default:
				c.Errors++
			}
		}
		s.mu.Unlock()
	}
}

// SleepUntil blocks until t or until ctx is done, and returns ctx's error in
// the latter case. It is the dispatcher's default Sleeper.
func SleepUntil(ctx context.Context, t time.Time) error {
	d := time.Until(t)
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
