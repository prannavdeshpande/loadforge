package health

import (
	"encoding/json"
	"strings"
	"testing"
)

func lagCalib(jitter, pass int64) *LagCalibration {
	return &LagCalibration{HostClass: "c6i-2xl", JitterP99US: jitter, PassP99US: pass}
}

// withLag turns healthy() into a run with per-worker dispatch lag. The
// merged p99 is given separately: it is read from the merged histogram,
// not derived from the members' values.
func withLag(in Inputs, merged int64, ms ...MemberLag) Inputs {
	in.LagP99US, in.LagMembers, in.LagPerWorker = i64(merged), ms, true
	return in
}

func lagBand(t *testing.T, r Result, worker string) LagBand {
	t.Helper()
	for _, b := range r.LagBands {
		if b.WorkerID == worker {
			return b
		}
	}
	t.Fatalf("no lag band for %s in %+v", worker, r.LagBands)
	return LagBand{}
}

func TestCalibratedLagBounds(t *testing.T) {
	for _, c := range []struct {
		name         string
		jitter, pass int64
		valid        int64
	}{
		{"headroom on the capacity step", 40, 300, 600},
		{"headroom on the jitter baseline when it is the larger", 350, 120, 700},
		{"floor on a quiet host", 20, 60, 200},
		{"zero evidence still has the floor", 0, 0, 200},
		{"never looser than the default", 40, 900, 1000},
		{"jitter above the default: still the default", 4000, 300, 1000},
		{"exactly at the default", 0, 500, 1000},
	} {
		v, d := CalibratedLagBounds(c.jitter, c.pass)
		if v != c.valid || d != DefaultThresholds().LagP99DegradedUS {
			t.Errorf("%s: bounds %d / %d, want %d / %d", c.name, v, d, c.valid, DefaultThresholds().LagP99DegradedUS)
		}
		th := DefaultThresholds()
		th.LagP99ValidUS, th.LagP99DegradedUS = v, d
		if err := th.Validate(); err != nil {
			t.Errorf("%s: derived bounds invalid: %v", c.name, err)
		}
	}
}

func TestOverridesLag(t *testing.T) {
	for raw, want := range map[string]bool{
		``: false, `null`: false, `{}`: false,
		`{"cpu_valid": 60}`:                                      false,
		`{"lag_p99_valid_us": 500}`:                              true,
		`{"lag_p99_degraded_us": 20000}`:                         true,
		`{"lag_p99_valid_us": 500, "lag_p99_degraded_us": 5000}`: true,
	} {
		got, err := OverridesLag(json.RawMessage(raw))
		if err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", raw, got, err, want)
		}
	}
	if _, err := OverridesLag(json.RawMessage(`[1]`)); err == nil {
		t.Error("non-object thresholds accepted")
	}
}

// A calibrated worker whose lag is within the default VALID bound but well
// above its own normal lag is DEGRADED: that is what calibration adds.
func TestCalibratedWorkerIsJudgedOnItsOwnLagBounds(t *testing.T) {
	in := withLag(healthy(), 400,
		MemberLag{WorkerID: "w1", P99US: i64(400), Calibration: lagCalib(30, 150)}, // VALID ≤ 300
		MemberLag{WorkerID: "w2", P99US: i64(250), Calibration: lagCalib(30, 150)},
	)
	r := eval(t, in)
	s := signal(t, r, SignalLagP99)
	if s.Verdict != Degraded || *s.Value != 400 || !strings.Contains(s.Detail, "decided by w1") {
		t.Errorf("signal %+v, want DEGRADED at w1's 400µs", s)
	}
	if b := lagBand(t, r, "w1"); b.Source != LagSourceCalibration || b.ValidUS != 300 || b.DegradedUS != 10_000 {
		t.Errorf("w1 band %+v", b)
	}

	// The same run without calibration is VALID on the defaults.
	for i := range in.LagMembers {
		in.LagMembers[i].Calibration = nil
	}
	if s := signal(t, eval(t, in), SignalLagP99); s.Verdict != Valid {
		t.Errorf("uncalibrated: %+v, want VALID", s)
	}
}

// Per-worker judging applies to uncalibrated runs too: one slow worker is
// not averaged away by the merged p99.
func TestOneSlowWorkerIsNotHiddenByTheMergedP99(t *testing.T) {
	in := withLag(healthy(), 300,
		MemberLag{WorkerID: "w1", P99US: i64(200)},
		MemberLag{WorkerID: "w2", P99US: i64(200)},
		MemberLag{WorkerID: "w3", P99US: i64(4000)},
	)
	in.Workers = 3
	in.ClockOffsetsNS, in.ClockOffsetErrsNS = offsets(0, 0, 0), offsets(0, 0, 0)
	s := signal(t, eval(t, in), SignalLagP99)
	if s.Verdict != Degraded || *s.Value != 4000 || !strings.Contains(s.Detail, "decided by w3") {
		t.Errorf("signal %+v, want DEGRADED decided by w3", s)
	}
}

// The merged p99 can exceed every worker's (each quantile's rank is rounded
// to the nearest count), so it is still judged: per-worker judging never
// makes the signal better than the merged check alone.
func TestMergedP99IsStillJudged(t *testing.T) {
	in := withLag(healthy(), 1500,
		MemberLag{WorkerID: "w1", P99US: i64(900)},
		MemberLag{WorkerID: "w2", P99US: i64(900)},
	)
	s := signal(t, eval(t, in), SignalLagP99)
	if s.Verdict != Degraded || *s.Value != 1500 || !strings.Contains(s.Detail, "decided by the merged p99") {
		t.Errorf("signal %+v, want DEGRADED on the merged 1500µs", s)
	}
}

// An override applies to every worker; profiles are ignored for lag.
func TestLagOverrideBeatsCalibration(t *testing.T) {
	in := withLag(healthy(), 400,
		MemberLag{WorkerID: "w1", P99US: i64(400), Calibration: lagCalib(30, 150)},
		MemberLag{WorkerID: "w2", P99US: i64(100)},
	)
	in.LagOverride = true
	th := DefaultThresholds()
	th.LagP99ValidUS = 500
	r, err := Evaluate(in, th)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"w1", "w2"} {
		if b := lagBand(t, r, w); b.Source != LagSourceOverride || b.ValidUS != 500 {
			t.Errorf("%s band %+v, want override 500", w, b)
		}
	}
	if s := signal(t, r, SignalLagP99); s.Verdict != Valid {
		t.Errorf("signal %+v, want VALID under the override", s)
	}
	// The evidence is still recorded for audit.
	if b := lagBand(t, r, "w1"); b.JitterP99US == nil || *b.JitterP99US != 30 || b.PassP99US == nil || *b.PassP99US != 150 {
		t.Errorf("w1 band lost its evidence: %+v", b)
	}
}

// A CPU override leaves the calibrated lag bounds in place.
func TestCPUOverrideKeepsCalibratedLagBounds(t *testing.T) {
	in := withLag(healthy(), 400, MemberLag{WorkerID: "w1", P99US: i64(400), Calibration: lagCalib(30, 150)})
	in.Workers, in.CPUOverride = 1, true
	r := eval(t, in)
	if b := lagBand(t, r, "w1"); b.Source != LagSourceCalibration {
		t.Errorf("band %+v, want calibration", b)
	}
	if s := signal(t, r, SignalLagP99); s.Verdict != Degraded {
		t.Errorf("signal %+v, want DEGRADED", s)
	}
}

func TestLagSkipsWorkersThatReleasedNothing(t *testing.T) {
	in := withLag(healthy(), 250,
		MemberLag{WorkerID: "w1", P99US: i64(250), Calibration: lagCalib(30, 150)},
		MemberLag{WorkerID: "w2", Calibration: lagCalib(0, 0)}, // VALID ≤ 200, but nothing to judge
	)
	if s := signal(t, eval(t, in), SignalLagP99); s.Verdict != Valid || *s.Value != 250 {
		t.Errorf("signal %+v, want VALID at 250µs", s)
	}
}

// Released requests with no worker's own p99 recorded is a result that
// disagrees with itself: unmeasured, never VALID.
func TestLagWithoutAnyWorkerP99IsUnmeasured(t *testing.T) {
	in := withLag(healthy(), 250, MemberLag{WorkerID: "w1"}, MemberLag{WorkerID: "w2"})
	s := signal(t, eval(t, in), SignalLagP99)
	if !s.Unmeasured || s.Verdict != Degraded {
		t.Errorf("signal %+v, want unmeasured", s)
	}
}

// A result written before migration 0009 has only the merged p99. Without
// a calibrated member it is judged as before; with one it is unmeasured,
// because the merged p99 can be below the worker that broke its bounds.
func TestLagWithoutPerWorkerValues(t *testing.T) {
	in := withLag(healthy(), 400, MemberLag{WorkerID: "w1"}, MemberLag{WorkerID: "w2"})
	in.LagPerWorker = false
	if s := signal(t, eval(t, in), SignalLagP99); s.Unmeasured || s.Verdict != Valid || *s.Value != 400 {
		t.Errorf("uncalibrated: %+v, want VALID on the merged 400µs", s)
	}

	in.LagMembers[1].Calibration = lagCalib(30, 150)
	r := eval(t, in)
	if s := signal(t, r, SignalLagP99); !s.Unmeasured || !strings.Contains(s.Detail, "w2") {
		t.Errorf("calibrated: %+v, want unmeasured naming w2", s)
	}
	if r.Verdict == Valid {
		t.Error("run VALID with an unmeasured lag signal")
	}

	// Under an override no member's calibrated bounds apply, so the merged
	// p99 is judged against the override.
	in.LagOverride = true
	if s := signal(t, eval(t, in), SignalLagP99); s.Unmeasured || s.Verdict != Valid {
		t.Errorf("override: %+v, want VALID", s)
	}
}

// Calibration never makes the lag signal better than the defaults would:
// for any evidence and any p99, the calibrated verdict is at least as bad.
func TestCalibrationNeverLoosensLag(t *testing.T) {
	for _, jitter := range []int64{0, 50, 150, 400, 600, 2000} {
		for _, pass := range []int64{0, 80, 250, 499, 500, 1000} {
			for _, p99 := range []int64{0, 150, 200, 450, 999, 1000, 1001, 9000, 10_000, 10_001} {
				calibrated := withLag(healthy(), p99, MemberLag{WorkerID: "w1", P99US: i64(p99), Calibration: lagCalib(jitter, pass)})
				plain := withLag(healthy(), p99, MemberLag{WorkerID: "w1", P99US: i64(p99)})
				calibrated.Workers, plain.Workers = 1, 1
				c, d := signal(t, eval(t, calibrated), SignalLagP99), signal(t, eval(t, plain), SignalLagP99)
				if rank(c.Verdict) < rank(d.Verdict) {
					t.Errorf("jitter %d pass %d p99 %d: calibrated %s better than default %s", jitter, pass, p99, c.Verdict, d.Verdict)
				}
			}
		}
	}
}

func TestDetailRecordsLagBands(t *testing.T) {
	in := withLag(healthy(), 400,
		MemberLag{WorkerID: "w1", P99US: i64(400), Calibration: lagCalib(30, 150)},
		MemberLag{WorkerID: "w2", P99US: i64(100)},
	)
	var d struct {
		LagBands []LagBand `json:"lag_bands"`
	}
	if err := json.Unmarshal(eval(t, in).Detail(), &d); err != nil {
		t.Fatal(err)
	}
	if len(d.LagBands) != 2 || d.LagBands[0].Source != LagSourceCalibration || d.LagBands[1].Source != LagSourceDefault ||
		d.LagBands[0].ValidUS != 300 || d.LagBands[1].ValidUS != 1000 || d.LagBands[0].HostClass != "c6i-2xl" {
		t.Errorf("lag_bands %+v", d.LagBands)
	}
}
