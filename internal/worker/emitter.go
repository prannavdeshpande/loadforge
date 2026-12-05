package worker

import (
	"context"
	"fmt"
	"log"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/loadforge/loadforge/internal/engine"
	"github.com/loadforge/loadforge/internal/procstat"
	"github.com/loadforge/loadforge/internal/transport"
)

// Publisher delivers one encoded snapshot. Calls are sequential and in seq
// order, so a publisher that writes to one partition keeps the order.
type Publisher interface {
	Publish(ctx context.Context, key, value []byte) error
}

// Rotator is the part of the engine the emitter drives.
type Rotator interface {
	Rotate() (engine.Interval, bool)
}

type EmitterConfig struct {
	Period         time.Duration // rotation period: one snapshot per period
	Buffer         int           // snapshots waiting for the publisher
	PublishTimeout time.Duration // per snapshot

	// CPU reads the process's CPU time for each snapshot (design.md §4.3).
	// Nil means procstat.Now. Tests inject a fake.
	CPU procstat.Source
	// GOMAXPROCS is reported with each CPU reading. 0 means
	// runtime.GOMAXPROCS(0) when the emitter is created.
	GOMAXPROCS int
}

// Emitter turns a run's intervals into snapshots with a contiguous seq and
// hands them to a Publisher (design.md §4.3).
//
// Rotation never waits on publishing. If the buffer is full or a publish
// fails, that snapshot is lost but its seq stays used, so the aggregator
// sees a gap and counts it against completeness. A seq is never reused.
type Emitter struct {
	ctx             context.Context // ends the emitter's work on a hard abort
	runID, workerID string
	cfg             EmitterConfig
	pub             Publisher

	mu      sync.Mutex // serialises seq assignment with closing out
	nextSeq uint64
	closed  bool

	out        chan outMsg
	senderDone chan struct{}
	failed     atomic.Int64

	gridStarted bool // set by Start, read by Finish; same owner
	stopGrid    chan struct{}
	gridDone    chan struct{}

	// Interval labels are wall(t0) + monotonic time since t0, so a wall
	// clock step during the run cannot make them go backwards or overlap.
	anchor     time.Time // t0, with its monotonic reading
	anchorWall time.Time // t0's wall reading only

	// CPU readings. Taken only on the rotation goroutine, then by Finish
	// once that goroutine has exited, so they need no lock. They are never
	// taken on the engine's dispatch path.
	cpuSrc     procstat.Source
	gomaxprocs int64
	cpuPrev    procstat.Reading
	cpuHave    bool // cpuPrev is a good reading
	cpuErrLog  bool // a failed reading has been logged
}

// cpuSample is one snapshot's CPU use. window 0 means no reading.
type cpuSample struct{ cpu, window int64 }

type outMsg struct {
	seq   uint64
	value []byte
	// delivered is closed by the sender once this snapshot is published.
	// Only the final snapshot has one.
	delivered chan struct{}
}

// NewEmitter starts the emitter's sender. Cancelling ctx abandons any
// snapshot not yet delivered; it is for a hard abort, not a normal stop.
func NewEmitter(ctx context.Context, runID, workerID string, pub Publisher, cfg EmitterConfig) *Emitter {
	e := &Emitter{
		ctx: ctx, runID: runID, workerID: workerID, cfg: cfg, pub: pub,
		out:        make(chan outMsg, cfg.Buffer),
		senderDone: make(chan struct{}),
		stopGrid:   make(chan struct{}),
		gridDone:   make(chan struct{}),
		cpuSrc:     cfg.CPU,
		gomaxprocs: int64(cfg.GOMAXPROCS),
	}
	if e.cpuSrc == nil {
		e.cpuSrc = procstat.Now
	}
	if e.gomaxprocs <= 0 {
		e.gomaxprocs = int64(runtime.GOMAXPROCS(0))
	}
	go e.send(ctx)
	return e
}

// Start rotates r on the grid t0 + k·Period, k = 1, 2, …, until r reports
// the run finished or Finish is called. A late rotation does not skip the
// next grid point, so there is one snapshot per period and seq k ends at
// about t0 + (k+1)·Period. Start is called at most once, before Finish.
//
// The CPU baseline is read at t0, not when Start is called, so the first
// snapshot's CPU does not include the wait for the START barrier.
func (e *Emitter) Start(r Rotator, t0 time.Time) {
	e.gridStarted = true
	e.anchor, e.anchorWall = t0, t0.Round(0)
	go func() {
		defer close(e.gridDone)
		baseline := time.NewTimer(time.Until(t0))
		select {
		case <-baseline.C:
		case <-e.stopGrid:
			baseline.Stop()
			return
		}
		e.readCPU()
		for k := 1; ; k++ {
			timer := time.NewTimer(time.Until(t0.Add(time.Duration(k) * e.cfg.Period)))
			select {
			case <-timer.C:
			case <-e.stopGrid:
				timer.Stop()
				return
			}
			iv, ok := r.Rotate()
			if !ok {
				return
			}
			e.emit(e.ctx, iv, "", e.readCPU())
		}
	}()
}

// Failed is the number of snapshots that were not delivered.
func (e *Emitter) Failed() int64 { return e.failed.Load() }

// Finish stops rotation, emits final as the last snapshot with reason, and
// waits until it is delivered or ctx is done. It returns the final seq,
// which the STOP ack reports, and an error if the final snapshot was not
// delivered. Finish is called once, after the run has ended, so that final
// really is the last interval.
func (e *Emitter) Finish(ctx context.Context, final engine.Interval, reason transport.StopReason) (uint64, error) {
	close(e.stopGrid)
	if e.gridStarted {
		<-e.gridDone // no rotation can race the final snapshot's seq or CPU reading
	}
	seq, delivered := e.emit(ctx, final, reason, e.readCPU())
	if delivered == nil {
		return seq, fmt.Errorf("worker: final snapshot %d was not queued", seq)
	}
	select {
	case <-delivered:
		return seq, nil
	case <-e.senderDone:
		// The sender closes delivered before it exits, so check again.
		select {
		case <-delivered:
			return seq, nil
		default:
			return seq, fmt.Errorf("worker: final snapshot %d was not delivered", seq)
		}
	case <-ctx.Done():
		return seq, fmt.Errorf("worker: final snapshot %d: %w", seq, ctx.Err())
	}
}

// readCPU takes a reading and returns the CPU used since the previous good
// one. Without a previous good reading (the baseline, an unstarted run, or
// after a failed reading) it returns no reading. A failure is logged once
// per run and also reads as no reading: the aggregator then treats the
// signal as unmeasured, never as idle.
func (e *Emitter) readCPU() cpuSample {
	r, err := e.cpuSrc()
	if err != nil {
		if !e.cpuErrLog {
			e.cpuErrLog = true
			log.Printf("worker: run %s: no CPU reading: %v", e.runID, err)
		}
		e.cpuHave = false
		return cpuSample{}
	}
	prev, had := e.cpuPrev, e.cpuHave
	e.cpuPrev, e.cpuHave = r, true
	if !had {
		return cpuSample{}
	}
	cpu, window := procstat.Delta(prev, r)
	return cpuSample{cpu: int64(cpu), window: int64(window)}
}

// emit encodes iv as the next snapshot and queues it. A reason marks the
// final snapshot, for which it returns a channel closed on delivery, or nil
// if it could not be queued.
func (e *Emitter) emit(ctx context.Context, iv engine.Interval, reason transport.StopReason, cpu cpuSample) (uint64, chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		panic("worker: snapshot emitted after the final one")
	}
	seq := e.nextSeq
	e.nextSeq++
	final := reason != ""
	if final {
		e.closed = true
		defer close(e.out)
	}

	// Take the length while both ends still carry their monotonic readings:
	// the labels below are wall-clock only.
	length := intervalNS(iv)
	if !e.anchor.IsZero() {
		iv.Start, iv.End = e.label(iv.Start), e.label(iv.End)
	}
	snap := toSnapshot(e.runID, e.workerID, seq, iv, reason)
	snap.IntervalNS = length
	snap.DispatchNS = int64(iv.DispatchWindow)
	snap.ExpectedMReq, snap.TargetMRate = iv.ExpectedMReq, iv.TargetMRate
	snap.CPUNS, snap.CPUWindowNS, snap.GOMAXPROCS = cpu.cpu, cpu.window, e.gomaxprocs
	value, err := transport.EncodeSnapshot(snap)
	if err != nil {
		// Not expected: the engine's intervals satisfy the invariants.
		e.failed.Add(1)
		log.Printf("worker: run %s: snapshot %d dropped: %v", e.runID, seq, err)
		return seq, nil
	}
	m := outMsg{seq: seq, value: value}

	if !final {
		select {
		case e.out <- m:
		default:
			e.failed.Add(1)
			log.Printf("worker: run %s: snapshot %d dropped: publisher is %d snapshots behind", e.runID, seq, cap(e.out))
		}
		return seq, nil
	}
	// The aggregator waits for the final snapshot, so it waits for room
	// rather than being dropped at once.
	m.delivered = make(chan struct{})
	select {
	case e.out <- m:
		return seq, m.delivered
	case <-ctx.Done():
		e.failed.Add(1)
		log.Printf("worker: run %s: final snapshot %d dropped: %v", e.runID, seq, ctx.Err())
		return seq, nil
	}
}

// intervalNS is iv's length on the monotonic clock. The engine stamps both
// ends with time.Now(), so Sub uses the monotonic readings. An interval
// without them (a run that never started) has length 0.
func intervalNS(iv engine.Interval) int64 {
	if iv.Start.IsZero() || iv.End.IsZero() || iv.End.Before(iv.Start) {
		return 0
	}
	return int64(iv.End.Sub(iv.Start))
}

func (e *Emitter) label(t time.Time) time.Time {
	return e.anchorWall.Add(t.Sub(e.anchor))
}

func (e *Emitter) send(ctx context.Context) {
	defer close(e.senderDone)
	key := transport.SnapshotKey(e.runID, e.workerID)
	for m := range e.out {
		pubCtx, cancel := context.WithTimeout(ctx, e.cfg.PublishTimeout)
		err := e.pub.Publish(pubCtx, key, m.value)
		cancel()
		if err != nil {
			e.failed.Add(1)
			log.Printf("worker: run %s: snapshot %d not delivered: %v", e.runID, m.seq, err)
			continue
		}
		if m.delivered != nil {
			close(m.delivered)
		}
	}
}

// toSnapshot converts an interval. A run that never started has an empty
// interval with no histograms.
func toSnapshot(runID, workerID string, seq uint64, iv engine.Interval, reason transport.StopReason) *transport.Snapshot {
	orEmpty := func(h *hdrhistogram.Histogram) *hdrhistogram.Histogram {
		if h == nil {
			return engine.NewHistogram()
		}
		return h
	}
	return &transport.Snapshot{
		RunID: runID, WorkerID: workerID, Seq: seq,
		IntervalStart: iv.Start, IntervalEnd: iv.End,
		Latency: orEmpty(iv.Latency), SendDelay: orEmpty(iv.SendDelay), DispatchLag: orEmpty(iv.DispatchLag),
		Intended: iv.Intended, OK: iv.OK, Errors: iv.Errors, Timeouts: iv.Timeouts,
		Dropped: iv.Dropped, Unfinished: iv.Unfinished, Clamped: iv.Clamped,
		Final: reason != "", Reason: reason,
	}
}
