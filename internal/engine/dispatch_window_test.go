package engine

import (
	"context"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/timingtest"
)

// achieved is Intended ÷ (rate × DispatchWindow), the verdict's achieved ÷
// target rate signal for one worker (design.md §5).
func achieved(iv Interval, rate float64) float64 {
	if iv.DispatchWindow <= 0 {
		return 0
	}
	return float64(iv.Intended) / (rate * iv.DispatchWindow.Seconds())
}

// checkWindows asserts that each interval's dispatch window lies within the
// interval and that the windows sum to the run's total.
func checkWindows(t *testing.T, ivs []Interval, total Interval) {
	t.Helper()
	var sum time.Duration
	for k, iv := range ivs {
		if iv.DispatchWindow < 0 || iv.DispatchWindow > iv.End.Sub(iv.Start) {
			t.Errorf("interval %d: dispatch window %v outside its length %v", k, iv.DispatchWindow, iv.End.Sub(iv.Start))
		}
		sum += iv.DispatchWindow
	}
	if sum != total.DispatchWindow {
		t.Errorf("intervals' dispatch windows sum to %v, total is %v", sum, total.DispatchWindow)
	}
}

// A healthy run with a long drain: the dispatch window is the scheduled
// span, and the rotations during the drain and the final interval carry
// none, so the drain cannot lower the achieved rate.
func TestDispatchWindowExcludesDrain(t *testing.T) {
	timingtest.Exclusive(t) // asserts the window ends within healthy lag of the schedule
	const rate, duration = 200, time.Second
	t0 := time.Now().Add(startLead)
	e, err := New(Config{
		Rate: rate, Duration: duration,
		MaxInFlight: 500, QueueDepth: 0,
		RequestTimeout: 2 * time.Second, DrainTimeout: 2 * time.Second,
	}, sleepDoer(700*time.Millisecond)) // the tail drains until ~1.7s
	if err != nil {
		t.Fatal(err)
	}
	rotated := rotateOnGrid(e, t0, 250*time.Millisecond)
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	ivs := append(<-rotated, res.Final)
	checkIntervalsCoverRun(t, t0, ivs[:len(ivs)-1], res)
	checkWindows(t, ivs, res.Total)

	if w := res.Total.DispatchWindow; w < duration || w > duration+healthyLagP99 {
		t.Errorf("dispatch window = %v, want the scheduled %v (+ at most %v of lag)", w, duration, healthyLagP99)
	}
	if run := res.Total.End.Sub(t0); run < duration+600*time.Millisecond {
		t.Fatalf("run lasted %v: the drain this test relies on did not happen", run)
	}
	drainOnly := 0
	for k, iv := range ivs {
		if !iv.Start.Before(e.rec.dispatchEnd) {
			drainOnly++
			if iv.DispatchWindow != 0 || iv.Intended != 0 {
				t.Errorf("interval %d starts at %v, in the drain: window %v, intended %d, want 0 and 0",
					k, iv.Start.Sub(t0), iv.DispatchWindow, iv.Intended)
			}
		}
	}
	if drainOnly < 3 {
		t.Errorf("%d drain-only intervals, want ≥ 3 (rotations at 1.25s, 1.5s and the final)", drainOnly)
	}
	if r := achieved(res.Total, rate); r < 0.99 || r > 1.01 {
		t.Errorf("achieved ÷ target = %.4f, want ≈ 1", r)
	}
}

// A dispatcher that runs 10% slow ends ~100ms behind on a 1s schedule. The
// window extends to its last overdue release, so the achieved rate falls to
// ≈ 1/1.1, while every request is still released.
func TestDispatchWindowExtendsWhileBehind(t *testing.T) {
	const rate, duration = 100, time.Second
	t0 := time.Now().Add(startLead)
	e, err := New(Config{
		Rate: rate, Duration: duration,
		MaxInFlight: 50, QueueDepth: 100,
		RequestTimeout: time.Second, DrainTimeout: time.Second,
		Sleeper: func(ctx context.Context, at time.Time) error {
			return SleepUntil(ctx, t0.Add(at.Sub(t0)*11/10))
		},
	}, sleepDoer(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	tot := res.Total
	if tot.Intended != rate {
		t.Errorf("intended = %d, want %d: a slow dispatcher must not skip requests", tot.Intended, rate)
	}
	// The last request, intended at 0.99s, is released at ≈ 1.089s.
	if w := tot.DispatchWindow; w < 1085*time.Millisecond || w > 1300*time.Millisecond {
		t.Errorf("dispatch window = %v, want ≈ 1.089s", w)
	}
	if r := achieved(tot, rate); r >= 0.95 || r < 0.75 {
		t.Errorf("achieved ÷ target = %.4f, want ≈ 0.92 (below the 0.95 DEGRADED bound)", r)
	}
}

func TestDispatchWindowEndsAtStop(t *testing.T) {
	const rate, stopAt = 100, 300 * time.Millisecond
	t0 := time.Now().Add(startLead)
	e, err := New(Config{
		Rate: rate, Duration: time.Hour,
		MaxInFlight: 10, QueueDepth: 10,
		RequestTimeout: time.Second, DrainTimeout: time.Second,
	}, sleepDoer(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(time.Until(t0.Add(stopAt)), e.Stop)
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	// The window ends at the moment of Stop, wherever the timer fired.
	if w, want := res.Total.DispatchWindow, e.stopAt.Sub(t0); w < want || w > want+healthyLagP99 {
		t.Errorf("dispatch window = %v, want the time to Stop, %v", w, want)
	}
	if r := achieved(res.Total, rate); r < 0.97 || r > 1.04 {
		t.Errorf("achieved ÷ target = %.4f, want ≈ 1", r)
	}
}

func TestDispatchWindowZeroWhenStoppedBeforeStart(t *testing.T) {
	e, err := New(Config{
		Rate: 100, Duration: time.Second,
		MaxInFlight: 1, RequestTimeout: time.Second, DrainTimeout: time.Second,
	}, sleepDoer(0))
	if err != nil {
		t.Fatal(err)
	}
	e.Stop()
	res, err := e.Run(context.Background(), time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if res.Total.Intended != 0 || res.Total.DispatchWindow != 0 || res.Final.DispatchWindow != 0 {
		t.Errorf("intended %d, window %v (final %v), want all 0", res.Total.Intended, res.Total.DispatchWindow, res.Final.DispatchWindow)
	}
}

func TestDispatchWindowClipsToT0(t *testing.T) {
	r := newRecorder(1)
	t0 := time.Now()
	r.start(t0, []Schedule{{t0: t0, mrate: 1000}})
	if w := r.dispatchWindowLocked(t0.Add(-time.Second), t0.Add(time.Second)); w != time.Second {
		t.Errorf("window from before t0 = %v, want 1s", w)
	}
	r.endDispatch(t0.Add(500 * time.Millisecond))
	if w := r.dispatchWindowLocked(t0.Add(250*time.Millisecond), t0.Add(time.Second)); w != 250*time.Millisecond {
		t.Errorf("window across the end = %v, want 250ms", w)
	}
	if w := r.dispatchWindowLocked(t0.Add(600*time.Millisecond), t0.Add(time.Second)); w != 0 {
		t.Errorf("window after the end = %v, want 0", w)
	}
}
