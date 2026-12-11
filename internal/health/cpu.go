package health

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

// CPU bound sources, as they appear in verdict_detail.cpu_bands.
const (
	CPUSourceOverride    = "override"    // the run's thresholds set cpu_valid or cpu_degraded
	CPUSourceCalibration = "calibration" // derived from the worker's calibration profile
	CPUSourceDefault     = "default"     // uncalibrated worker: the default bounds
)

// CPUCalibration is the CPU evidence of the calibration profile a worker
// reported in its PREPARE ack (design.md §9).
type CPUCalibration struct {
	HostClass string
	// PassPct is the CPU of the capacity step. It is reported, not used in
	// the bounds: a 1s p95 at that rate can exceed a 10s step's average.
	PassPct float64
	// StrainPct is the CPU at which the scheduler fell behind during
	// calibration (dispatch lag or drops); nil if it never did below the
	// CPU bound.
	StrainPct *float64
}

// MemberCPU is one member's CPU p95 and the calibration it reported.
type MemberCPU struct {
	WorkerID string
	// P95 is this worker's CPU p95 (run_results.cpu_p95_by_worker); nil
	// when it released nothing, or when the result does not record
	// per-worker values (Inputs.CPUPerWorker false).
	P95         *float64
	Calibration *CPUCalibration // nil = uncalibrated
}

// CPUBand is the CPU bounds one worker was judged against.
type CPUBand struct {
	WorkerID  string   `json:"worker_id"`
	Valid     float64  `json:"valid"`
	Degraded  float64  `json:"degraded"`
	Source    string   `json:"source"`
	P95       *float64 `json:"p95,omitempty"`
	HostClass string   `json:"host_class,omitempty"`
	StrainPct *float64 `json:"strain_pct,omitempty"`
}

// CalibratedCPUBounds derives a worker's CPU bounds from its calibration
// (design.md §5): DEGRADED ≤ min(85, strain) and VALID ≤ min(70, DEGRADED)
// when the scheduler was seen to strain, else the defaults, each rounded
// down to 0.1%. Calibration never loosens a bound: it measured nothing
// above the VALID CPU bound, and a host that strained at a lower CPU is
// INVALID above it. Between the capacity step's CPU and the strain point
// the run's own dispatch-lag and drop signals guard the measurement.
func CalibratedCPUBounds(strainPct *float64) (valid, degraded float64) {
	d := DefaultThresholds()
	valid, degraded = d.CPUValid, d.CPUDegraded
	if strainPct != nil {
		degraded = floorTenth(min(degraded, *strainPct))
		valid = floorTenth(min(valid, degraded))
	}
	return valid, degraded
}

// floorTenth rounds down to 0.1. The epsilon keeps a value such as 55.3,
// whose ×10 lands a hair below 553 in binary, from rounding to 55.2.
func floorTenth(v float64) float64 { return math.Floor(v*10+1e-9) / 10 }

// OverridesCPU reports whether a run's threshold overrides (runs.thresholds)
// set either CPU bound. If so, the override's CPU bounds apply to every
// worker and calibration profiles are ignored for CPU, so an override's
// VALID bound is never paired with a profile's DEGRADED bound.
func OverridesCPU(raw json.RawMessage) (bool, error) {
	return overrides(raw, "cpu_valid", "cpu_degraded")
}

// overrides reports whether a run's threshold overrides set any of keys.
func overrides(raw json.RawMessage, keys ...string) (bool, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return false, nil
	}
	var set map[string]json.RawMessage
	if err := json.Unmarshal(raw, &set); err != nil {
		return false, fmt.Errorf("health: thresholds: %w", err)
	}
	for _, k := range keys {
		if _, ok := set[k]; ok {
			return true, nil
		}
	}
	return false, nil
}

// cpuBands gives every member its bounds, by precedence: the run's
// override, else its calibration, else the defaults.
func cpuBands(in Inputs, t Thresholds) []CPUBand {
	bands := make([]CPUBand, 0, len(in.CPUMembers))
	for _, m := range in.CPUMembers {
		b := CPUBand{WorkerID: m.WorkerID, P95: m.P95}
		if m.Calibration != nil {
			b.HostClass, b.StrainPct = m.Calibration.HostClass, m.Calibration.StrainPct
		}
		switch {
		case in.CPUOverride:
			b.Valid, b.Degraded, b.Source = t.CPUValid, t.CPUDegraded, CPUSourceOverride
		case m.Calibration != nil:
			b.Valid, b.Degraded = CalibratedCPUBounds(m.Calibration.StrainPct)
			b.Source = CPUSourceCalibration
		default:
			b.Valid, b.Degraded, b.Source = t.CPUValid, t.CPUDegraded, CPUSourceDefault
		}
		bands = append(bands, b)
	}
	return bands
}

// cpuSignal judges each worker's CPU p95 against its own bounds; the signal
// is the worst of them. Its value is the p95 of the worker that decided
// it (the highest p95 among the workers at the worst verdict).
//
// A result without per-worker values (written before migration 0008)
// holds only the highest p95; it is judged against the strictest bounds
// of any member, which can only make the verdict worse, never better.
// in.CPUP95Percent must be set.
func cpuSignal(in Inputs, t Thresholds, bands []CPUBand) Signal {
	runMax := *in.CPUP95Percent
	sig := Signal{Name: SignalCPU, Unit: "percent"}
	if len(bands) == 0 {
		// No member list (a caller that predates per-worker bounds): the
		// run's bounds apply to the highest p95.
		sig.Value, sig.Verdict = &runMax, lowerIsBetter(runMax, t.CPUValid, t.CPUDegraded)
		return sig
	}
	if !in.CPUPerWorker {
		valid, degraded := bands[0].Valid, bands[0].Degraded
		for _, b := range bands[1:] {
			valid, degraded = min(valid, b.Valid), min(degraded, b.Degraded)
		}
		sig.Value, sig.Verdict = &runMax, lowerIsBetter(runMax, valid, degraded)
		sig.Detail = fmt.Sprintf("no per-worker p95 recorded: highest p95 judged against the strictest bounds, VALID ≤ %.1f%%, DEGRADED ≤ %.1f%%", valid, degraded)
		return sig
	}

	var (
		decided *CPUBand
		verdict = Valid
		parts   []string
		seenMax bool
	)
	for i := range bands {
		b := &bands[i]
		if b.P95 == nil {
			continue // released nothing: no CPU to judge
		}
		p := *b.P95
		seenMax = seenMax || p == runMax
		v := lowerIsBetter(p, b.Valid, b.Degraded)
		if decided == nil || rank(v) > rank(verdict) || (v == verdict && p > *decided.P95) {
			decided, verdict = b, v
		}
		parts = append(parts, fmt.Sprintf("%s %.1f%% (%s: VALID ≤ %.1f%%, DEGRADED ≤ %.1f%%) %s", b.WorkerID, p, b.Source, b.Valid, b.Degraded, v))
	}
	if decided == nil || !seenMax {
		return Signal{Name: SignalCPU, Unmeasured: true,
			Detail: fmt.Sprintf("per-worker CPU p95 does not agree with the run's highest p95 %.1f%%", runMax)}
	}
	sig.Value, sig.Verdict = decided.P95, verdict
	sig.Detail = "decided by " + decided.WorkerID + "; " + strings.Join(parts, "; ")
	return sig
}
