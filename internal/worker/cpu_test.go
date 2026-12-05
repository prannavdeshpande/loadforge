package worker

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/engine"
	"github.com/loadforge/loadforge/internal/procstat"
	"github.com/loadforge/loadforge/internal/transport"
)

// fakeCPU is a procstat.Source that reports a fixed CPU percent of procs
// processors: every reading's CPU is percent/100 × procs × time since the
// first reading. fail lists the (1-based) calls that return an error.
type fakeCPU struct {
	percent float64
	procs   int

	mu       sync.Mutex
	base     time.Time
	readings []procstat.Reading // successful ones, in order
	calls    int
	fail     map[int]bool
}

func (f *fakeCPU) read() (procstat.Reading, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail[f.calls] {
		return procstat.Reading{}, errors.New("getrusage: injected failure")
	}
	now := time.Now()
	if f.base.IsZero() {
		f.base = now
	}
	r := procstat.Reading{At: now, CPU: time.Duration(f.percent / 100 * float64(f.procs) * float64(now.Sub(f.base)))}
	f.readings = append(f.readings, r)
	return r, nil
}

func (f *fakeCPU) taken() []procstat.Reading {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]procstat.Reading(nil), f.readings...)
}

func cpuEmitter(pub Publisher, cpu *fakeCPU) *Emitter {
	return NewEmitter(context.Background(), "run-1", "w1", pub, EmitterConfig{
		Period: testPeriod, Buffer: 16, PublishTimeout: time.Second, CPU: cpu.read, GOMAXPROCS: cpu.procs,
	})
}

func snapPercent(s *transport.Snapshot) (float64, bool) {
	return procstat.Percent(time.Duration(s.CPUNS), time.Duration(s.CPUWindowNS), s.GOMAXPROCS)
}

// runGrid starts em at t0, lets it rotate for n periods, then finishes it.
func runGrid(t *testing.T, em *Emitter, t0 time.Time, n int) {
	t.Helper()
	g := &gridRotator{last: t0}
	em.Start(g, t0)
	time.Sleep(time.Until(t0.Add(time.Duration(n)*testPeriod + testPeriod/2)))
	if _, err := em.Finish(context.Background(), g.stop(), transport.ReasonCompleted); err != nil {
		t.Fatal(err)
	}
}

func TestEmitterReportsCPUPerSnapshot(t *testing.T) {
	pub := &memPub{}
	cpu := &fakeCPU{percent: 40, procs: 4}
	em := cpuEmitter(pub, cpu)
	t0 := time.Now().Add(2 * testPeriod) // a START barrier in the future
	runGrid(t, em, t0, 3)

	snaps := pub.delivered()
	checkStream(t, snaps, transport.ReasonCompleted)
	readings := cpu.taken()
	if len(readings) != len(snaps)+1 {
		t.Fatalf("%d CPU readings for %d snapshots, want one baseline plus one per snapshot", len(readings), len(snaps))
	}
	// The baseline is read at t0, not while waiting for the barrier.
	if readings[0].At.Before(t0) {
		t.Errorf("CPU baseline read %v before t0", t0.Sub(readings[0].At))
	}
	var window int64
	for i, s := range snaps {
		if s.GOMAXPROCS != 4 {
			t.Errorf("seq %d: gomaxprocs = %d, want 4", s.Seq, s.GOMAXPROCS)
		}
		// Each snapshot covers exactly the time between two readings.
		if want := int64(readings[i+1].At.Sub(readings[i].At)); s.CPUWindowNS != want {
			t.Errorf("seq %d: cpu_window_ns = %d, want %d", s.Seq, s.CPUWindowNS, want)
		}
		p, ok := snapPercent(s)
		if !ok || math.Abs(p-40) > 0.01 {
			t.Errorf("seq %d: CPU %.3f%% (ok=%v), want 40%%", s.Seq, p, ok)
		}
		window += s.CPUWindowNS
	}
	// The windows tile the run from t0 to the final snapshot: no CPU time
	// falls between two snapshots.
	if want := int64(readings[len(readings)-1].At.Sub(readings[0].At)); window != want {
		t.Errorf("CPU windows sum to %d, readings span %d", window, want)
	}
}

func TestEmitterUnstartedRunHasNoCPUReading(t *testing.T) {
	pub := &memPub{}
	cpu := &fakeCPU{percent: 40, procs: 2}
	em := cpuEmitter(pub, cpu)
	now := time.Now()
	if _, err := em.Finish(context.Background(), engine.Interval{Start: now, End: now, TargetMRate: 1000}, transport.ReasonStop); err != nil {
		t.Fatal(err)
	}
	s := pub.delivered()
	if len(s) != 1 || s[0].CPUNS != 0 || s[0].CPUWindowNS != 0 || s[0].GOMAXPROCS != 2 {
		t.Fatalf("unstarted run: %+v", s)
	}
}

// A failed reading is "no reading" for the snapshot it ends and for the
// one after (which has no good baseline), never a made-up value.
func TestEmitterFailedCPUReadingIsNoReading(t *testing.T) {
	pub := &memPub{}
	// Call 1 is the baseline, call 3 ends seq 1.
	cpu := &fakeCPU{percent: 25, procs: 1, fail: map[int]bool{3: true}}
	em := cpuEmitter(pub, cpu)
	runGrid(t, em, time.Now(), 4)

	snaps := pub.delivered()
	checkStream(t, snaps, transport.ReasonCompleted)
	if len(snaps) < 4 {
		t.Fatalf("%d snapshots, want at least 4", len(snaps))
	}
	for _, s := range snaps {
		p, ok := snapPercent(s)
		switch s.Seq {
		case 1, 2:
			if s.CPUWindowNS != 0 || s.CPUNS != 0 {
				t.Errorf("seq %d: cpu %d over %d, want no reading", s.Seq, s.CPUNS, s.CPUWindowNS)
			}
		default:
			if !ok || math.Abs(p-25) > 0.01 {
				t.Errorf("seq %d: CPU %.3f%% (ok=%v), want 25%%", s.Seq, p, ok)
			}
		}
	}
}

// The real source: a busy goroutine shows up as CPU in the snapshot.
func TestEmitterRealCPUSource(t *testing.T) {
	if _, err := procstat.Now(); err != nil {
		t.Skip(err)
	}
	pub := &memPub{}
	em := NewEmitter(context.Background(), "run-1", "w1", pub, EmitterConfig{Period: testPeriod, Buffer: 16, PublishTimeout: time.Second})
	var stop atomic.Bool
	go func() {
		for n := 0; !stop.Load(); n++ { // spin: CPU the reading must see
		}
	}()
	runGrid(t, em, time.Now(), 2)
	stop.Store(true)
	for _, s := range pub.delivered() {
		if s.CPUWindowNS <= 0 || s.CPUNS <= 0 {
			t.Errorf("seq %d: cpu %d over %d with a goroutine spinning", s.Seq, s.CPUNS, s.CPUWindowNS)
		}
	}
}
