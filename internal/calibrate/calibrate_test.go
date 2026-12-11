package calibrate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/timingtest"
	"github.com/loadforge/loadforge/internal/transport"
)

// fakeStepper returns scripted health per rate.
type fakeStepper struct {
	steps func(rate float64) Step
	rates []float64
	err   error
}

func (f *fakeStepper) Step(_ context.Context, rate float64, _ time.Duration) (Step, error) {
	f.rates = append(f.rates, rate)
	if f.err != nil {
		return Step{}, f.err
	}
	return f.steps(rate), nil
}

func healthy(rate float64) Step {
	return Step{Intended: int64(rate), OK: int64(rate), LagP99US: 200, CPUPercent: 10}
}

func ramp() RampConfig {
	return RampConfig{StartRate: 500, Factor: 2, MaxRate: 8000, StepDuration: time.Second, Limits: DefaultLimits()}
}

func TestRampStopsAtTheFirstStepBreakingALimit(t *testing.T) {
	for name, tc := range map[string]struct {
		breakAt  float64
		mut      func(*Step)
		failWith string
	}{
		"dispatch lag": {2000, func(s *Step) { s.LagP99US = 1001 }, "dispatch lag"},
		"drops":        {4000, func(s *Step) { s.Dropped = 1 }, "generator_dropped"},
		"cpu":          {1000, func(s *Step) { s.CPUPercent = 70.1 }, "CPU"},
		"no release":   {2000, func(s *Step) { s.Intended = 0 }, "nothing was released"},
	} {
		f := &fakeStepper{steps: func(rate float64) Step {
			s := healthy(rate)
			if rate >= tc.breakAt {
				tc.mut(&s)
			}
			return s
		}}
		capacity, steps, err := Ramp(context.Background(), f, ramp())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if capacity != tc.breakAt/2 {
			t.Errorf("%s: capacity %v, want the last passing rate %v", name, capacity, tc.breakAt/2)
		}
		last := steps[len(steps)-1]
		if last.Passed || !strings.Contains(last.Failed, tc.failWith) || last.RatePerSec != tc.breakAt {
			t.Errorf("%s: last step %+v", name, last)
		}
		if f.rates[len(f.rates)-1] != tc.breakAt {
			t.Errorf("%s: kept ramping past the failure: %v", name, f.rates)
		}
	}
}

func TestRampLimitsAreInclusive(t *testing.T) {
	f := &fakeStepper{steps: func(rate float64) Step {
		return Step{Intended: 1, LagP99US: 1000, Dropped: 0, CPUPercent: 70}
	}}
	capacity, _, err := Ramp(context.Background(), f, ramp())
	if err != nil || capacity != 8000 {
		t.Errorf("exactly at every bound: capacity %v, %v", capacity, err)
	}
}

func TestRampFirstStepFailingMeansZeroCapacity(t *testing.T) {
	f := &fakeStepper{steps: func(rate float64) Step { s := healthy(rate); s.Dropped = 3; return s }}
	capacity, steps, err := Ramp(context.Background(), f, ramp())
	if err != nil || capacity != 0 || len(steps) != 1 {
		t.Errorf("capacity %v, %d steps, %v", capacity, len(steps), err)
	}
}

func TestRampEndsExactlyAtMaxRate(t *testing.T) {
	c := ramp()
	c.MaxRate = 3000 // 500, 1000, 2000, then 3000 rather than 4000
	f := &fakeStepper{steps: healthy}
	capacity, _, err := Ramp(context.Background(), f, c)
	if err != nil || capacity != 3000 {
		t.Fatalf("capacity %v, %v", capacity, err)
	}
	if want := []float64{500, 1000, 2000, 3000}; len(f.rates) != len(want) || f.rates[3] != 3000 {
		t.Errorf("rates %v, want %v", f.rates, want)
	}
}

func TestRampStepErrorIsReturned(t *testing.T) {
	f := &fakeStepper{err: errors.New("target down")}
	if _, _, err := Ramp(context.Background(), f, ramp()); err == nil || !strings.Contains(err.Error(), "target down") {
		t.Errorf("err %v", err)
	}
}

func TestRampConfigValidate(t *testing.T) {
	for name, mut := range map[string]func(*RampConfig){
		"zero start":     func(c *RampConfig) { c.StartRate = 0 },
		"max below":      func(c *RampConfig) { c.MaxRate = 100 },
		"factor 1":       func(c *RampConfig) { c.Factor = 1 },
		"zero step":      func(c *RampConfig) { c.StepDuration = 0 },
		"zero lag limit": func(c *RampConfig) { c.Limits.LagP99US = 0 },
		"negative drops": func(c *RampConfig) { c.Limits.MaxDropped = -1 },
	} {
		c := ramp()
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func validProfile() Profile {
	return Profile{
		MethodVersion: MethodVersion, HostClass: "c6i-2xl", Hostname: "h1", NumCPU: runtime.NumCPU(),
		GOMAXPROCS: runtime.GOMAXPROCS(0), GoVersion: runtime.Version(), Target: InProcessTarget,
		MeasuredAt: time.Now().UTC().Truncate(time.Second), CapacityRPS: 4000, Limits: DefaultLimits(),
		Jitter: Jitter{RatePerSec: 100, DurationMS: 20_000, Intended: 2000, P50US: 30, P99US: 80, P999US: 150, MaxUS: 400},
		Steps:  []Step{{RatePerSec: 4000, Passed: true}},
	}
}

func TestProfileRoundTripAndHostCheck(t *testing.T) {
	p := validProfile()
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := p.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	got, err := LoadForThisHost(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.CapacityRPS != 4000 || got.HostClass != "c6i-2xl" || !got.MeasuredAt.Equal(p.MeasuredAt) {
		t.Errorf("loaded %+v", got)
	}

	other := validProfile()
	other.NumCPU++
	if err := other.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadForThisHost(path); err == nil || !strings.Contains(err.Error(), "recalibrate") {
		t.Errorf("profile from another host: %v", err)
	}
}

func TestProfileValidateAndStrictDecode(t *testing.T) {
	for name, mut := range map[string]func(*Profile){
		"old method":     func(p *Profile) { p.MethodVersion = MethodVersion + 1 },
		"bad host class": func(p *Profile) { p.HostClass = "a b" },
		"negative cap":   func(p *Profile) { p.CapacityRPS = -1 },
		"no steps":       func(p *Profile) { p.Steps = nil },
		"no cpu counts":  func(p *Profile) { p.NumCPU = 0 },
		"no time":        func(p *Profile) { p.MeasuredAt = time.Time{} },
	} {
		p := validProfile()
		mut(&p)
		if p.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// A typo in a hand-edited profile is an error, not a silent default.
	b, _ := json.Marshal(validProfile())
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	m["capacity_rsp"] = 1e9
	b, _ = json.Marshal(m)
	path := filepath.Join(t.TempDir(), "p.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadForThisHost(path); err == nil {
		t.Error("unknown field accepted")
	}
}

// TestCalibrateAgainstTheInProcessStub runs the real engine: a short
// jitter baseline and a two-step ramp. It checks that everything is
// measured and recorded, not how fast this machine is.
func TestCalibrateAgainstTheInProcessStub(t *testing.T) {
	if testing.Short() {
		t.Skip("generates load for ~4s")
	}
	timingtest.Exclusive(t)
	url, stop, err := StartInProcessStub()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	s := &EngineStepper{URL: url, Method: "GET", MaxInFlight: 100, QueueDepth: 1000, RequestTimeout: time.Second, Lead: 50 * time.Millisecond}
	p, err := Calibrate(context.Background(), s, Options{
		HostClass: "test", Target: InProcessTarget, JitterRate: 100, JitterDuration: time.Second, Pause: 100 * time.Millisecond,
		Ramp: RampConfig{StartRate: 100, Factor: 2, MaxRate: 200, StepDuration: time.Second, Limits: DefaultLimits()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.Jitter.Intended < 99 || p.Jitter.Intended > 101 || p.Jitter.MaxUS < p.Jitter.P99US {
		t.Errorf("jitter %+v", p.Jitter)
	}
	if len(p.Steps) == 0 || len(p.Steps) > 2 {
		t.Fatalf("steps %+v", p.Steps)
	}
	for _, st := range p.Steps {
		want := int64(st.RatePerSec) // one second per step
		if st.Intended < want-1 || st.Intended > want+1 || st.OK+st.Errors+st.Timeouts != st.Intended {
			t.Errorf("step %+v: requests skipped or lost", st)
		}
		if st.CPUPercent <= 0 {
			t.Errorf("step %+v: CPU not measured", st)
		}
	}
	// Capacity is whatever passed; it is never above the last passing rate.
	if p.CapacityRPS != 0 && !p.Steps[0].Passed {
		t.Errorf("capacity %v with a failed first step", p.CapacityRPS)
	}
}

// rampedProfile runs the ramp over scripted steps and wraps the result in
// a profile, as Calibrate does.
func rampedProfile(t *testing.T, steps func(rate float64) Step) Profile {
	t.Helper()
	capacity, ss, err := Ramp(context.Background(), &fakeStepper{steps: steps}, ramp())
	if err != nil {
		t.Fatal(err)
	}
	p := validProfile()
	p.CapacityRPS, p.Steps = capacity, ss
	return p
}

// cpuAt reports CPU proportional to rate: 10% at 500 req/s, 80% at 4000.
func cpuAt(rate float64) float64 { return rate / 50 }

func TestCalibrationEvidence(t *testing.T) {
	ptr := func(v float64) *float64 { return &v }
	for _, c := range []struct {
		name      string
		breakAt   float64 // first rate that breaks a limit; 0 = none
		breakWith func(s *Step)
		pass      float64
		strain    *float64
	}{
		{name: "lag", breakAt: 2000, breakWith: func(s *Step) { s.LagP99US = 5000 }, pass: 20, strain: ptr(40)},
		{name: "drops", breakAt: 2000, breakWith: func(s *Step) { s.Dropped = 3 }, pass: 20, strain: ptr(40)},
		// The CPU bound stops the ramp at 4000 req/s (80% > 70%): no
		// scheduler strain was seen below the default bounds.
		{name: "cpu", pass: 40},
		{name: "nothing released", breakAt: 2000, breakWith: func(s *Step) { s.Intended = 0 }, pass: 20},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := rampedProfile(t, func(rate float64) Step {
				s := healthy(rate)
				s.CPUPercent = cpuAt(rate)
				if c.breakAt > 0 && rate >= c.breakAt {
					c.breakWith(&s)
				}
				return s
			})
			got, err := p.Calibration()
			if err != nil {
				t.Fatal(err)
			}
			if got.HostClass != p.HostClass || !got.MeasuredAt.Equal(p.MeasuredAt) || got.PassPct != c.pass {
				t.Errorf("calibration %+v, want pass %v", got, c.pass)
			}
			switch {
			case c.strain == nil && got.StrainPct != nil:
				t.Errorf("strain %v, want none", *got.StrainPct)
			case c.strain != nil && (got.StrainPct == nil || *got.StrainPct != *c.strain):
				t.Errorf("strain %v, want %v", got.StrainPct, *c.strain)
			}
		})
	}
}

// The lag evidence is the jitter baseline and the capacity step's lag p99,
// never a failing step's.
func TestCalibrationLagEvidence(t *testing.T) {
	p := rampedProfile(t, func(rate float64) Step {
		s := healthy(rate)
		s.LagP99US = int64(rate / 10) // 50, 100, 200µs, then 400µs at 4000
		if rate >= 4000 {
			s.LagP99US = 5000
		}
		return s
	})
	got, err := p.Calibration()
	if err != nil {
		t.Fatal(err)
	}
	want := transport.LagCalibration{JitterP50US: 30, JitterP99US: 80, JitterP999US: 150, JitterMaxUS: 400, PassP99US: 200}
	if got.Lag == nil || *got.Lag != want {
		t.Errorf("lag evidence %+v, want %+v", got.Lag, want)
	}

	p.Jitter = Jitter{}
	if c, err := p.Calibration(); err == nil {
		t.Errorf("profile without a jitter baseline accepted: %+v", c)
	}
	p.Jitter = Jitter{Intended: 10, P50US: 90, P99US: 80, P999US: 150, MaxUS: 400}
	if c, err := p.Calibration(); err == nil {
		t.Errorf("profile with unordered jitter accepted: %+v", c)
	}
}

// A ramp that reached -max-rate without failing reports no strain.
func TestCalibrationEvidenceEveryStepPassed(t *testing.T) {
	p := rampedProfile(t, healthy) // 10% CPU throughout
	got, err := p.Calibration()
	if err != nil {
		t.Fatal(err)
	}
	if got.PassPct != 10 || got.StrainPct != nil || p.CapacityRPS != 8000 {
		t.Errorf("calibration %+v at capacity %v", got, p.CapacityRPS)
	}
}

// Steps are judged again by the stop rule against the profile's limits,
// not by their stored Passed / Failed fields, and the result must agree
// with the profile's capacity.
func TestCalibrationEvidenceRejectsInconsistentProfiles(t *testing.T) {
	base := func() Profile {
		return rampedProfile(t, func(rate float64) Step {
			s := healthy(rate)
			if rate >= 2000 {
				s.LagP99US = 5000
			}
			return s
		})
	}
	for name, mut := range map[string]func(*Profile){
		"no passing step":        func(p *Profile) { p.Steps = p.Steps[len(p.Steps)-1:]; p.CapacityRPS = 0 },
		"capacity mismatch":      func(p *Profile) { p.CapacityRPS = 2000 },
		"ramp went on":           func(p *Profile) { p.Steps = append(p.Steps, healthy(4000)); p.Steps[3].RatePerSec = 4000 },
		"stored Passed is a lie": func(p *Profile) { p.Steps[0].LagP99US = 5000 },
		"negative CPU":           func(p *Profile) { p.Steps[1].CPUPercent = -1 },
	} {
		p := base()
		mut(&p)
		if c, err := p.Calibration(); err == nil {
			t.Errorf("%s: accepted, %+v", name, c)
		}
	}
	p := base()
	if _, err := p.Calibration(); err != nil {
		t.Errorf("unchanged profile: %v", err)
	}
}
