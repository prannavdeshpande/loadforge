package health

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Dispatch-lag bound sources, as they appear in verdict_detail.lag_bands:
// the same names as the CPU sources.
const (
	LagSourceOverride    = CPUSourceOverride    // the run's thresholds set lag_p99_valid_us or lag_p99_degraded_us
	LagSourceCalibration = CPUSourceCalibration // derived from the worker's calibration profile
	LagSourceDefault     = CPUSourceDefault     // uncalibrated worker, or one whose ack carried no lag evidence
)

// The calibrated VALID dispatch-lag bound is LagHeadroom × the worker's
// own normal lag, never below LagFloorUS and never above the default
// (design.md §5).
const (
	LagHeadroom = 2
	LagFloorUS  = 200
)

// LagCalibration is the dispatch-lag evidence of the calibration profile a
// worker reported in its PREPARE ack (design.md §9), in microseconds.
type LagCalibration struct {
	HostClass string
	// JitterP99US is the jitter baseline's p99: the idle scheduler at a
	// low rate.
	JitterP99US int64
	// PassP99US is the capacity step's dispatch-lag p99: the highest rate
	// the worker accepts, sustained within every VALID bound.
	PassP99US int64
}

// MemberLag is one member's own dispatch-lag p99 and its lag evidence.
type MemberLag struct {
	WorkerID string
	// P99US is this worker's dispatch-lag p99, read from its own merged
	// lag histogram (run_results.lag_p99_by_worker); nil when it released
	// nothing, or when the result does not record per-worker values
	// (Inputs.LagPerWorker false).
	P99US       *int64
	Calibration *LagCalibration // nil = no lag evidence: the defaults apply
}

// LagBand is the dispatch-lag bounds one worker was judged against.
type LagBand struct {
	WorkerID    string `json:"worker_id"`
	ValidUS     int64  `json:"valid_us"`
	DegradedUS  int64  `json:"degraded_us"`
	Source      string `json:"source"`
	P99US       *int64 `json:"p99_us,omitempty"`
	HostClass   string `json:"host_class,omitempty"`
	JitterP99US *int64 `json:"jitter_p99_us,omitempty"`
	PassP99US   *int64 `json:"pass_p99_us,omitempty"`
}

// CalibratedLagBounds derives a worker's dispatch-lag bounds from its
// calibration (design.md §5): VALID ≤ min(default, max(LagFloorUS,
// LagHeadroom × max(jitter p99, capacity-step p99))), DEGRADED the
// default. Calibration never loosens a bound: the ramp's own stop limit
// is the default VALID bound, so it measured nothing above it. The
// capacity step's p99 is part of the evidence because a run at the
// calibrated capacity naturally lags more than the idle baseline does; the
// headroom and the floor absorb histogram resolution and the difference
// between a 10s step and a whole run.
func CalibratedLagBounds(jitterP99US, passP99US int64) (validUS, degradedUS int64) {
	d := DefaultThresholds()
	validUS = min(d.LagP99ValidUS, max(LagFloorUS, LagHeadroom*max(jitterP99US, passP99US)))
	return validUS, d.LagP99DegradedUS
}

// OverridesLag reports whether a run's threshold overrides (runs.thresholds)
// set either dispatch-lag bound. If so, the override's lag bounds apply to
// every worker and calibration profiles are ignored for dispatch lag.
func OverridesLag(raw json.RawMessage) (bool, error) {
	return overrides(raw, "lag_p99_valid_us", "lag_p99_degraded_us")
}

// lagBands gives every member its bounds, by precedence: the run's
// override, else its calibration, else the defaults.
func lagBands(in Inputs, t Thresholds) []LagBand {
	bands := make([]LagBand, 0, len(in.LagMembers))
	for _, m := range in.LagMembers {
		b := LagBand{WorkerID: m.WorkerID, P99US: m.P99US}
		if c := m.Calibration; c != nil {
			j, p := c.JitterP99US, c.PassP99US
			b.HostClass, b.JitterP99US, b.PassP99US = c.HostClass, &j, &p
		}
		switch {
		case in.LagOverride:
			b.ValidUS, b.DegradedUS, b.Source = t.LagP99ValidUS, t.LagP99DegradedUS, LagSourceOverride
		case m.Calibration != nil:
			b.ValidUS, b.DegradedUS = CalibratedLagBounds(m.Calibration.JitterP99US, m.Calibration.PassP99US)
			b.Source = LagSourceCalibration
		default:
			b.ValidUS, b.DegradedUS, b.Source = t.LagP99ValidUS, t.LagP99DegradedUS, LagSourceDefault
		}
		bands = append(bands, b)
	}
	return bands
}

// lagSignal is the worst of the merged dispatch-lag p99 judged against the
// run's bounds and each worker's own p99 judged against its own bounds.
//
// The merged check stays because the merged p99 can exceed every worker's:
// the histogram rounds each quantile's rank to the nearest count, so two
// workers of 160 releases each are read at rank 158, the merged 320 at
// rank 317. Judging workers alone could therefore pass a run that the
// merged check fails; together they are never more lenient than either.
//
// A result without per-worker values (written before migration 0009)
// cannot be judged against a calibrated worker's bounds, and the merged
// p99 can be below the worker that broke them, so the signal is then
// unmeasured; with no calibrated member the merged p99 is judged as
// before. in.LagP99US must be set.
func lagSignal(in Inputs, t Thresholds, bands []LagBand) Signal {
	merged := *in.LagP99US
	mergedVerdict := lowerIsBetter(float64(merged), float64(t.LagP99ValidUS), float64(t.LagP99DegradedUS))
	mergedPart := fmt.Sprintf("merged %dµs (run: VALID ≤ %dµs, DEGRADED ≤ %dµs) %s", merged, t.LagP99ValidUS, t.LagP99DegradedUS, mergedVerdict)
	sig := Signal{Name: SignalLagP99, Unit: "us"}
	value := func(v int64) *float64 { f := float64(v); return &f }

	if len(bands) == 0 {
		// No member list (a caller that predates per-worker bounds).
		sig.Value, sig.Verdict = value(merged), mergedVerdict
		return sig
	}
	if !in.LagPerWorker {
		for _, b := range bands {
			if b.Source == LagSourceCalibration {
				return Signal{Name: SignalLagP99, Unmeasured: true,
					Detail: "no per-worker dispatch-lag p99 recorded: worker " + b.WorkerID + "'s calibrated bounds cannot be applied"}
			}
		}
		sig.Value, sig.Verdict = value(merged), mergedVerdict
		sig.Detail = "no per-worker p99 recorded: " + mergedPart
		return sig
	}

	var (
		decided *LagBand
		verdict = Valid
		parts   []string
	)
	for i := range bands {
		b := &bands[i]
		if b.P99US == nil {
			continue // released nothing: no lag to judge
		}
		p := *b.P99US
		v := lowerIsBetter(float64(p), float64(b.ValidUS), float64(b.DegradedUS))
		if decided == nil || rank(v) > rank(verdict) || (v == verdict && p > *decided.P99US) {
			decided, verdict = b, v
		}
		parts = append(parts, fmt.Sprintf("%s %dµs (%s: VALID ≤ %dµs, DEGRADED ≤ %dµs) %s", b.WorkerID, p, b.Source, b.ValidUS, b.DegradedUS, v))
	}
	if decided == nil {
		return Signal{Name: SignalLagP99, Unmeasured: true,
			Detail: fmt.Sprintf("requests were released (merged p99 %dµs) but no worker's own dispatch-lag p99 is recorded", merged)}
	}
	if rank(mergedVerdict) > rank(verdict) {
		sig.Value, sig.Verdict = value(merged), mergedVerdict
		sig.Detail = "decided by the merged p99; " + mergedPart + "; " + strings.Join(parts, "; ")
		return sig
	}
	sig.Value, sig.Verdict = value(*decided.P99US), verdict
	sig.Detail = "decided by " + decided.WorkerID + "; " + mergedPart + "; " + strings.Join(parts, "; ")
	return sig
}
