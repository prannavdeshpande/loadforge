package procstat

import "time"

// Reading is the process's cumulative CPU time at a moment on the monotonic
// clock. CPU use over an interval is the difference of two readings.
type Reading struct {
	At  time.Time     // from time.Now(), with its monotonic reading
	CPU time.Duration // user + system time used so far
}

// Source takes a Reading. Now is the real one; tests inject fakes.
type Source func() (Reading, error)

// Now reads the process's CPU time, then the monotonic clock. It is one
// getrusage call and does not allocate on the heap, so it can run once per
// snapshot without disturbing the engine.
func Now() (Reading, error) {
	cpu, err := ProcessCPU()
	if err != nil {
		return Reading{}, err
	}
	return Reading{At: time.Now(), CPU: cpu}, nil
}

// Delta is the CPU used and the monotonic time elapsed from a to b. Both
// are 0 if b is not after a, or if CPU went backwards (a reading from
// another source), so a bad pair reads as "no reading", never as a value.
func Delta(a, b Reading) (cpu, window time.Duration) {
	window = b.At.Sub(a.At)
	cpu = b.CPU - a.CPU
	if window <= 0 || cpu < 0 {
		return 0, 0
	}
	return cpu, window
}

// Percent is cpu ÷ (window × gomaxprocs) × 100. It is not capped at 100:
// threads outside GOMAXPROCS (blocked in syscalls, for instance) can push
// it higher, and a reading above the bound must stay above it. It reports
// false when there is no window or no processor to divide by.
func Percent(cpu, window time.Duration, gomaxprocs int64) (float64, bool) {
	if window <= 0 || gomaxprocs < 1 || cpu < 0 {
		return 0, false
	}
	return 100 * float64(cpu) / (float64(window) * float64(gomaxprocs)), true
}
