package procstat

import (
	"testing"
	"time"
)

func TestProcessCPUAdvances(t *testing.T) {
	a, err := Now()
	if err != nil {
		t.Skip(err)
	}
	deadline := time.Now().Add(50 * time.Millisecond)
	x := 0
	for time.Now().Before(deadline) {
		x++
	}
	b, _ := Now()
	cpu, window := Delta(a, b)
	if cpu <= 0 || window < 50*time.Millisecond || x == 0 {
		t.Errorf("busy 50ms: cpu %v over %v", cpu, window)
	}
}

func TestDelta(t *testing.T) {
	t0 := time.Now()
	for name, c := range map[string]struct {
		a, b        Reading
		cpu, window time.Duration
	}{
		"normal":        {Reading{t0, time.Second}, Reading{t0.Add(time.Second), 1500 * time.Millisecond}, 500 * time.Millisecond, time.Second},
		"idle":          {Reading{t0, time.Second}, Reading{t0.Add(time.Second), time.Second}, 0, time.Second},
		"same instant":  {Reading{t0, 0}, Reading{t0, time.Millisecond}, 0, 0},
		"backwards":     {Reading{t0.Add(time.Second), 0}, Reading{t0, time.Millisecond}, 0, 0},
		"cpu went down": {Reading{t0, time.Second}, Reading{t0.Add(time.Second), 0}, 0, 0},
	} {
		cpu, window := Delta(c.a, c.b)
		if cpu != c.cpu || window != c.window {
			t.Errorf("%s: Delta = %v over %v, want %v over %v", name, cpu, window, c.cpu, c.window)
		}
	}
}

func TestPercent(t *testing.T) {
	for _, c := range []struct {
		cpu, window time.Duration
		procs       int64
		want        float64
		ok          bool
	}{
		{time.Second, time.Second, 4, 25, true},
		{2800 * time.Millisecond, time.Second, 4, 70, true},
		{5 * time.Second, time.Second, 4, 125, true}, // not capped
		{0, time.Second, 4, 0, true},
		{time.Second, 0, 4, 0, false},
		{time.Second, time.Second, 0, 0, false},
	} {
		got, ok := Percent(c.cpu, c.window, c.procs)
		if ok != c.ok || got != c.want {
			t.Errorf("Percent(%v, %v, %d) = %v, %v; want %v, %v", c.cpu, c.window, c.procs, got, ok, c.want, c.ok)
		}
	}
}
