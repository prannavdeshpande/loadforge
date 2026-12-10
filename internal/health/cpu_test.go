package health

import (
	"encoding/json"
	"strings"
	"testing"
)

func calib(strain *float64) *CPUCalibration {
	return &CPUCalibration{HostClass: "c6i-2xl", PassPct: 30, StrainPct: strain}
}

// withMembers turns healthy() into a run with per-worker CPU: the run's
// highest p95 is the members' maximum, as the aggregator writes it.
func withMembers(in Inputs, ms ...MemberCPU) Inputs {
	in.Workers, in.CPUMembers, in.CPUPerWorker = len(ms), ms, true
	in.ClockOffsetsNS, in.ClockOffsetErrsNS = nil, nil
	for range ms {
		in.ClockOffsetsNS = append(in.ClockOffsetsNS, i64(0))
		in.ClockOffsetErrsNS = append(in.ClockOffsetErrsNS, i64(0))
	}
	var hi *float64
	for _, m := range ms {
		if m.P95 != nil && (hi == nil || *m.P95 > *hi) {
			hi = m.P95
		}
	}
	in.CPUP95Percent = hi
	return in
}

func band(t *testing.T, r Result, worker string) CPUBand {
	t.Helper()
	for _, b := range r.CPUBands {
		if b.WorkerID == worker {
			return b
		}
	}
	t.Fatalf("no CPU band for %s in %+v", worker, r.CPUBands)
	return CPUBand{}
}

func TestCalibratedCPUBounds(t *testing.T) {
	for _, c := range []struct {
		name          string
		strain        *float64
		valid, degrad float64
	}{
		{"no strain seen: defaults", nil, 70, 85},
		{"strain above both defaults: never loosened", f64(97), 70, 85},
		{"strain between the defaults", f64(78.46), 70, 78.4},
		{"strain below the VALID default", f64(55.3), 55.3, 55.3},
		{"rounded down, not to nearest", f64(42.99), 42.9, 42.9},
		{"zero", f64(0), 0, 0},
	} {
		v, d := CalibratedCPUBounds(c.strain)
		if v != c.valid || d != c.degrad {
			t.Errorf("%s: bounds %v / %v, want %v / %v", c.name, v, d, c.valid, c.degrad)
		}
		th := DefaultThresholds()
		th.CPUValid, th.CPUDegraded = v, d
		if err := th.Validate(); err != nil {
			t.Errorf("%s: derived bounds invalid: %v", c.name, err)
		}
	}
}

func TestOverridesCPU(t *testing.T) {
	for raw, want := range map[string]bool{
		``: false, `null`: false, `{}`: false,
		`{"lag_p99_valid_us": 500, "lag_p99_degraded_us": 5000}`: false,
		`{"cpu_valid": 60}`:                     true,
		`{"cpu_degraded": 90}`:                  true,
		`{"cpu_valid": 50, "cpu_degraded": 60}`: true,
	} {
		got, err := OverridesCPU(json.RawMessage(raw))
		if err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", raw, got, err, want)
		}
	}
	if _, err := OverridesCPU(json.RawMessage(`[1]`)); err == nil {
		t.Error("non-object thresholds accepted")
	}
}

// A calibrated worker is judged on its own bounds. Below 70% the two
// bounds coincide at the strain point: a worker that strained at 50% is
// VALID up to 50% and INVALID above it. Between 70% and 85% the strain
// point is the DEGRADED bound.
func TestCalibratedWorkerIsJudgedOnItsOwnBounds(t *testing.T) {
	for _, c := range []struct {
		strain *float64
		p95    float64
		want   Verdict
	}{
		{f64(50), 50, Valid},
		{f64(50), 50.1, Invalid},
		{f64(78), 70, Valid},
		{f64(78), 75, Degraded},
		{f64(78), 78.1, Invalid},
		{nil, 80, Degraded}, // calibrated without strain: the defaults
	} {
		r := eval(t, withMembers(healthy(), MemberCPU{WorkerID: "w1", P95: f64(c.p95), Calibration: calib(c.strain)}))
		if s := signal(t, r, SignalCPU); s.Verdict != c.want || s.Value == nil || *s.Value != c.p95 {
			t.Errorf("strain %v, p95 %v: %+v, want %s", c.strain, c.p95, s, c.want)
		}
		if b := band(t, r, "w1"); b.Source != CPUSourceCalibration || b.HostClass != "c6i-2xl" {
			t.Errorf("band %+v", b)
		}
	}
}

// Each worker is judged against its own bounds and the signal is the worst.
// The busier, uncalibrated worker is VALID under the defaults; the quieter
// calibrated one is over its strain point, and decides the signal.
func TestMixedCalibratedAndUncalibratedWorkers(t *testing.T) {
	in := withMembers(healthy(),
		MemberCPU{WorkerID: "w1", P95: f64(65)},                              // default: VALID
		MemberCPU{WorkerID: "w2", P95: f64(48), Calibration: calib(f64(45))}, // strained at 45: INVALID
	)
	r := eval(t, in)
	s := signal(t, r, SignalCPU)
	if s.Verdict != Invalid || s.Value == nil || *s.Value != 48 || !strings.Contains(s.Detail, "decided by w2") {
		t.Errorf("signal %+v, want INVALID decided by w2 at 48%%", s)
	}
	if r.Verdict != Invalid {
		t.Errorf("verdict %s", r.Verdict)
	}
	if b := band(t, r, "w1"); b.Source != CPUSourceDefault || b.Valid != 70 || b.Degraded != 85 {
		t.Errorf("w1 band %+v", b)
	}
	if b := band(t, r, "w2"); b.Source != CPUSourceCalibration || b.Valid != 45 || b.Degraded != 45 {
		t.Errorf("w2 band %+v", b)
	}

	// An uncalibrated worker is not unmeasured: with both within their
	// bounds the run is VALID.
	in.CPUMembers[1].P95 = f64(44)
	in.CPUP95Percent = f64(65)
	if r := eval(t, in); r.Verdict != Valid {
		t.Errorf("both within bounds: %s, %+v", r.Verdict, signal(t, r, SignalCPU))
	}
}

// Among workers at the same verdict, the highest p95 is reported.
func TestCPUReportsTheHighestP95AtTheWorstVerdict(t *testing.T) {
	r := eval(t, withMembers(healthy(),
		MemberCPU{WorkerID: "w1", P95: f64(30), Calibration: calib(f64(60))},
		MemberCPU{WorkerID: "w2", P95: f64(55)},
		MemberCPU{WorkerID: "w3", P95: f64(20)},
	))
	if s := signal(t, r, SignalCPU); s.Verdict != Valid || *s.Value != 55 || !strings.Contains(s.Detail, "decided by w2") {
		t.Errorf("signal %+v", s)
	}
}

// A per-run CPU override applies to every worker, calibrated or not, and
// replaces both CPU bounds: a partial override takes the default for the
// other bound, never a profile's.
func TestCPUOverrideBeatsCalibration(t *testing.T) {
	for _, c := range []struct {
		raw           string
		valid, degrad float64
	}{
		{`{"cpu_valid": 60, "cpu_degraded": 80}`, 60, 80},
		{`{"cpu_valid": 60}`, 60, 85},
		{`{"cpu_degraded": 75}`, 70, 75},
	} {
		th, err := ParseThresholds(json.RawMessage(c.raw))
		if err != nil {
			t.Fatal(err)
		}
		in := withMembers(healthy(),
			MemberCPU{WorkerID: "w1", P95: f64(58), Calibration: calib(f64(40))}, // INVALID on its profile
			MemberCPU{WorkerID: "w2", P95: f64(20)},
		)
		if in.CPUOverride, err = OverridesCPU(json.RawMessage(c.raw)); err != nil {
			t.Fatal(err)
		}
		r, err := Evaluate(in, th)
		if err != nil {
			t.Fatal(err)
		}
		if s := signal(t, r, SignalCPU); s.Verdict != Valid {
			t.Errorf("%s: %+v, want VALID under the override", c.raw, s)
		}
		for _, w := range []string{"w1", "w2"} {
			if b := band(t, r, w); b.Source != CPUSourceOverride || b.Valid != c.valid || b.Degraded != c.degrad {
				t.Errorf("%s: %s band %+v", c.raw, w, b)
			}
		}
	}
}

// Overrides of other signals leave calibration in charge of CPU.
func TestNonCPUOverrideKeepsCalibratedBounds(t *testing.T) {
	raw := json.RawMessage(`{"lag_p99_valid_us": 2000, "lag_p99_degraded_us": 20000}`)
	th, err := ParseThresholds(raw)
	if err != nil {
		t.Fatal(err)
	}
	in := withMembers(healthy(), MemberCPU{WorkerID: "w1", P95: f64(58), Calibration: calib(f64(40))})
	if in.CPUOverride, err = OverridesCPU(raw); err != nil {
		t.Fatal(err)
	}
	r, err := Evaluate(in, th)
	if err != nil {
		t.Fatal(err)
	}
	if s := signal(t, r, SignalCPU); s.Verdict != Invalid {
		t.Errorf("%+v, want INVALID on the calibrated bounds", s)
	}
}

// A worker that released nothing has no p95 and is not judged, but its
// bounds are still recorded.
func TestCPUSkipsWorkersThatReleasedNothing(t *testing.T) {
	r := eval(t, withMembers(healthy(),
		MemberCPU{WorkerID: "w1", P95: f64(40)},
		MemberCPU{WorkerID: "w2", Calibration: calib(f64(10))},
	))
	if s := signal(t, r, SignalCPU); s.Verdict != Valid || *s.Value != 40 {
		t.Errorf("signal %+v", s)
	}
	if b := band(t, r, "w2"); b.P95 != nil || b.Valid != 10 {
		t.Errorf("w2 band %+v", b)
	}
}

// A result without per-worker p95 (written before migration 0008) judges
// the highest p95 against the strictest member bounds: never better than
// judging each worker on its own.
func TestCPUWithoutPerWorkerValuesUsesTheStrictestBounds(t *testing.T) {
	in := healthy()
	in.CPUMembers = []MemberCPU{{WorkerID: "w1"}, {WorkerID: "w2", Calibration: calib(f64(50))}}
	in.CPUP95Percent = f64(55)
	r := eval(t, in)
	if s := signal(t, r, SignalCPU); s.Verdict != Invalid || *s.Value != 55 || !strings.Contains(s.Detail, "strictest") {
		t.Errorf("signal %+v", s)
	}
}

// Per-worker values that disagree with the run's highest p95 are not
// trusted: the signal is unmeasured.
func TestCPUPerWorkerMismatchIsUnmeasured(t *testing.T) {
	for name, mut := range map[string]func(*Inputs){
		"max differs":       func(in *Inputs) { in.CPUP95Percent = f64(41) },
		"no worker has p95": func(in *Inputs) { in.CPUMembers[0].P95 = nil },
	} {
		in := withMembers(healthy(), MemberCPU{WorkerID: "w1", P95: f64(40)})
		mut(&in)
		r := eval(t, in)
		if s := signal(t, r, SignalCPU); !s.Unmeasured || s.Verdict != Degraded {
			t.Errorf("%s: %+v, want unmeasured", name, s)
		}
	}
}

// The bounds each worker was judged against are stored with the verdict.
func TestDetailRecordsCPUBands(t *testing.T) {
	r := eval(t, withMembers(healthy(), MemberCPU{WorkerID: "w1", P95: f64(40), Calibration: calib(f64(60))}))
	var d struct {
		CPUBands []CPUBand `json:"cpu_bands"`
	}
	if err := json.Unmarshal(r.Detail(), &d); err != nil {
		t.Fatal(err)
	}
	if len(d.CPUBands) != 1 || d.CPUBands[0].Source != CPUSourceCalibration || d.CPUBands[0].Valid != 60 ||
		d.CPUBands[0].StrainPct == nil || *d.CPUBands[0].StrainPct != 60 {
		t.Errorf("cpu_bands %+v", d.CPUBands)
	}
}
