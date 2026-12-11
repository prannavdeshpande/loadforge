package health

import (
	"encoding/json"
	"fmt"
	"time"
)

// Signal names, as they appear in verdict_detail.
const (
	SignalAborted           = "aborted"
	SignalLagP99            = "dispatch_lag_p99"
	SignalAchievedRate      = "achieved_rate"
	SignalDropped           = "generator_dropped"
	SignalCompleteness      = "snapshot_completeness"
	SignalCPU               = "worker_cpu_p95"
	SignalClockSpread       = "clock_offset_spread"
	SignalWorkerLost        = "worker_lost"
	SignalProtocolViolation = "protocol_violation"
)

// Inputs are a run's health measurements. A nil pointer means the signal
// was not measured, which is never VALID (design.md §5, §6.1).
type Inputs struct {
	Aborted bool // the run ended ABORTED: always INVALID
	Workers int  // members of the run

	// HasResult is false when the aggregator has no result for the run;
	// every signal derived from snapshots is then unmeasured.
	HasResult bool

	LagP99US *int64 // merged dispatch-lag p99; nil when nothing was released
	// LagMembers lists every member with its own dispatch-lag p99 and lag
	// evidence, so each worker is judged against its own bounds as well as
	// the merged p99 against the run's (design.md §5). LagPerWorker is
	// false when the result holds only the merged p99 (written before
	// migration 0009); the P99US fields are then nil. LagOverride is true
	// when the run's thresholds set a lag bound (OverridesLag): t's lag
	// bounds then apply to every worker.
	LagMembers   []MemberLag
	LagPerWorker bool
	LagOverride  bool

	Intended int64
	Dropped  int64
	// ExpectedReleases is how many releases the workers' schedules called
	// for during their dispatch windows, summed over every snapshot of
	// every worker (run_results.expected_mreq_total / 1000, snapshot field
	// expected_mreq). It is the integral of each worker's schedule rate
	// over its window, so it follows mid-run rate changes (RATE) and leaves
	// out time before t0 and the drain. Nil when a merged snapshot did not
	// report it (version 4 or older); the rate signal is then unmeasured.
	ExpectedReleases *float64
	// DispatchWindowNS is the summed dispatch window
	// (run_results.dispatch_ns_total), reported in the rate signal's detail
	// only. Nil when a merged snapshot did not report it.
	DispatchWindowNS *int64

	// TargetRateMismatches lists the members whose final snapshot reports a
	// schedule rate (target_mrate) other than the last rate the run
	// commanded: a worker that acknowledged a RATE without applying it, or
	// applied one it was not sent. Each is a protocol violation.
	TargetRateMismatches []string

	ExpectedSnapshots, ReceivedSnapshots int64

	CPUP95Percent *float64 // highest per-worker p95 (run_results.cpu_p95_pct); nil = unmeasured
	// CPUMembers lists every member with its own CPU p95 and calibration,
	// so each worker is judged against its own bounds (design.md §5).
	// CPUPerWorker is false when the result holds only the highest p95
	// (written before migration 0008); the P95 fields are then nil.
	// CPUOverride is true when the run's thresholds set a CPU bound
	// (OverridesCPU): t's CPU bounds then apply to every worker.
	CPUMembers   []MemberCPU
	CPUPerWorker bool
	CPUOverride  bool

	// ClockOffsetsNS is each worker's wall clock minus the controller's,
	// measured by clock probes, and ClockOffsetErrsNS the bound on each
	// estimate's error: the true offset is within offset ± err. One of
	// each per worker; any nil makes the spread unmeasured (design.md §5).
	ClockOffsetsNS    []*int64
	ClockOffsetErrsNS []*int64

	LostWorkers        []string
	ProtocolViolations int64 // protocol_violation events plus rejected snapshots
}

// Signal is one health signal's evaluation.
type Signal struct {
	Name       string   `json:"name"`
	Verdict    Verdict  `json:"verdict"`
	Value      *float64 `json:"value,omitempty"` // nil when unmeasured or not numeric
	Unit       string   `json:"unit,omitempty"`
	Unmeasured bool     `json:"unmeasured,omitempty"`
	Detail     string   `json:"detail,omitempty"`
}

// Result is a run's verdict with the signals behind it.
type Result struct {
	Verdict    Verdict    `json:"verdict"`
	Signals    []Signal   `json:"signals"`
	Thresholds Thresholds `json:"thresholds"`
	Degraded   []string   `json:"degraded,omitempty"`   // signals at DEGRADED
	Invalid    []string   `json:"invalid,omitempty"`    // signals at INVALID
	Unmeasured []string   `json:"unmeasured,omitempty"` // signals not measured (counted as DEGRADED)
	// CPUBands are the CPU bounds each member was judged against and where
	// they came from; Thresholds' CPU bounds apply only to workers whose
	// source is override or default.
	CPUBands []CPUBand `json:"cpu_bands,omitempty"`
	// LagBands are the dispatch-lag bounds each member was judged against
	// and where they came from; Thresholds' lag bounds apply to the merged
	// p99 and to workers whose source is override or default.
	LagBands []LagBand `json:"lag_bands,omitempty"`
}

// Detail is the JSON stored in runs.verdict_detail.
func (r Result) Detail() json.RawMessage {
	b, err := json.Marshal(r)
	if err != nil {
		// Only finite floats and plain types: cannot fail.
		panic(fmt.Sprintf("health: marshal verdict detail: %v", err))
	}
	return b
}

func rank(v Verdict) int {
	switch v {
	case Valid:
		return 0
	case Degraded:
		return 1
	}
	return 2
}

// Worst returns the worse of two verdicts.
func Worst(a, b Verdict) Verdict {
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// Evaluate computes a run's verdict: the worst of its signals. t must be
// valid (ParseThresholds and DefaultThresholds return valid ones).
func Evaluate(in Inputs, t Thresholds) (Result, error) {
	if err := t.Validate(); err != nil {
		return Result{}, err
	}
	r := Result{Verdict: Valid, Thresholds: t}
	add := func(s Signal) {
		if s.Unmeasured {
			s.Verdict, s.Value = Degraded, nil
			r.Unmeasured = append(r.Unmeasured, s.Name)
		} else {
			switch s.Verdict {
			case Degraded:
				r.Degraded = append(r.Degraded, s.Name)
			case Invalid:
				r.Invalid = append(r.Invalid, s.Name)
			}
		}
		r.Verdict = Worst(r.Verdict, s.Verdict)
		r.Signals = append(r.Signals, s)
	}
	num := func(v float64) *float64 { return &v }
	unmeasured := func(name, why string) Signal { return Signal{Name: name, Unmeasured: true, Detail: why} }
	noResult := "the aggregator has no result for the run"

	// Ending ABORTED is INVALID whatever else was measured.
	if in.Aborted {
		add(Signal{Name: SignalAborted, Verdict: Invalid, Detail: "the run was aborted"})
	}

	// Each member's lag bounds are recorded whether or not it was measured.
	r.LagBands = lagBands(in, t)
	switch {
	case !in.HasResult:
		add(unmeasured(SignalLagP99, noResult))
	case in.LagP99US == nil:
		add(unmeasured(SignalLagP99, "no request was released"))
	default:
		add(lagSignal(in, t, r.LagBands))
	}

	switch {
	case !in.HasResult:
		add(unmeasured(SignalAchievedRate, noResult))
	case in.ExpectedReleases == nil:
		add(unmeasured(SignalAchievedRate, "a merged snapshot did not report its expected releases (snapshot version 4 or older)"))
	case *in.ExpectedReleases <= 0:
		add(unmeasured(SignalAchievedRate, "nothing was scheduled: no dispatch window"))
	default:
		ratio := float64(in.Intended) / *in.ExpectedReleases
		detail := fmt.Sprintf("%d released of %.3f scheduled", in.Intended, *in.ExpectedReleases)
		if in.DispatchWindowNS != nil {
			detail += fmt.Sprintf(" over %v of dispatch window", time.Duration(*in.DispatchWindowNS))
		}
		add(Signal{Name: SignalAchievedRate, Value: num(ratio), Unit: "ratio", Detail: detail,
			Verdict: higherIsBetter(ratio, t.RateValid, t.RateDegraded)})
	}

	switch {
	case !in.HasResult:
		add(unmeasured(SignalDropped, noResult))
	case in.Intended <= 0:
		add(unmeasured(SignalDropped, "no request was released"))
	default:
		ratio := float64(in.Dropped) / float64(in.Intended)
		v := Invalid
		switch {
		case in.Dropped == 0:
			v = Valid
		case ratio <= t.DroppedDegraded:
			v = Degraded
		}
		add(Signal{Name: SignalDropped, Value: num(ratio), Unit: "ratio", Verdict: v,
			Detail: fmt.Sprintf("%d of %d intended", in.Dropped, in.Intended)})
	}

	switch {
	case !in.HasResult:
		add(unmeasured(SignalCompleteness, noResult))
	case in.ExpectedSnapshots <= 0:
		add(unmeasured(SignalCompleteness, "no snapshot was expected"))
	default:
		ratio := float64(in.ReceivedSnapshots) / float64(in.ExpectedSnapshots)
		v := Invalid
		switch {
		case in.ReceivedSnapshots >= in.ExpectedSnapshots:
			v = Valid
		case ratio >= t.CompletenessDegraded:
			v = Degraded
		}
		add(Signal{Name: SignalCompleteness, Value: num(ratio), Unit: "ratio", Verdict: v,
			Detail: fmt.Sprintf("%d of %d snapshots", in.ReceivedSnapshots, in.ExpectedSnapshots)})
	}

	// Worker CPU comes from the snapshots (design.md §4.5), so it needs a
	// result like the other snapshot-derived signals. Each member's bounds
	// are recorded whether or not it was measured.
	r.CPUBands = cpuBands(in, t)
	switch {
	case !in.HasResult:
		add(unmeasured(SignalCPU, noResult))
	case in.CPUP95Percent == nil:
		add(unmeasured(SignalCPU, "not every worker that released requests reported CPU for each of those snapshots"))
	default:
		add(cpuSignal(in, t, r.CPUBands))
	}

	add(clockSpread(in, t))

	if n := len(in.LostWorkers); n > 0 {
		add(Signal{Name: SignalWorkerLost, Verdict: Invalid, Value: num(float64(n)),
			Detail: fmt.Sprintf("lost mid-run: %v", in.LostWorkers)})
	} else {
		add(Signal{Name: SignalWorkerLost, Verdict: Valid, Value: num(0)})
	}

	if n := in.ProtocolViolations + int64(len(in.TargetRateMismatches)); n > 0 {
		sig := Signal{Name: SignalProtocolViolation, Verdict: Invalid, Value: num(float64(n))}
		if len(in.TargetRateMismatches) > 0 {
			sig.Detail = fmt.Sprintf("final schedule rate differs from the commanded rate on %v", in.TargetRateMismatches)
		}
		add(sig)
	} else {
		add(Signal{Name: SignalProtocolViolation, Verdict: Valid, Value: num(0)})
	}
	return r, nil
}

// clockSpread bands the spread of worker clock offsets (max − min) using
// each estimate's error bound: VALID only if the largest spread the
// measurements allow is within the VALID bound, INVALID only if the
// smallest spread they allow is beyond the DEGRADED bound, DEGRADED
// otherwise. A measurement too coarse to tell is therefore DEGRADED, never
// VALID and never INVALID. The value reported is the spread of the point
// estimates. One worker has no spread.
func clockSpread(in Inputs, t Thresholds) Signal {
	if in.Workers == 1 {
		var zero float64
		return Signal{Name: SignalClockSpread, Value: &zero, Unit: "ns", Verdict: Valid, Detail: "one worker: no spread"}
	}
	n := in.Workers
	if n == 0 || len(in.ClockOffsetsNS) != n || len(in.ClockOffsetErrsNS) != n {
		return Signal{Name: SignalClockSpread, Unmeasured: true,
			Detail: fmt.Sprintf("%d offsets and %d error bounds for %d workers", len(in.ClockOffsetsNS), len(in.ClockOffsetErrsNS), n)}
	}
	var lo, hi, loDown, hiUp, loUp, hiDown int64
	for i := range n {
		o, e := in.ClockOffsetsNS[i], in.ClockOffsetErrsNS[i]
		if o == nil || e == nil || *e < 0 {
			return Signal{Name: SignalClockSpread, Unmeasured: true, Detail: "a worker's clock offset was not measured"}
		}
		down, up := *o-*e, *o+*e
		if i == 0 {
			lo, hi, loDown, hiUp, loUp, hiDown = *o, *o, down, up, up, down
			continue
		}
		lo, hi = min(lo, *o), max(hi, *o)
		loDown, hiUp = min(loDown, down), max(hiUp, up)
		loUp, hiDown = min(loUp, up), max(hiDown, down)
	}
	worst := hiUp - loDown
	best := max(0, hiDown-loUp)
	v := Degraded
	switch {
	case worst <= t.ClockSpreadValidNS:
		v = Valid
	case best > t.ClockSpreadDegradedNS:
		v = Invalid
	}
	spread := float64(hi - lo)
	return Signal{Name: SignalClockSpread, Value: &spread, Unit: "ns", Verdict: v,
		Detail: fmt.Sprintf("between %d and %d ns given each worker's error bound", best, worst)}
}

func lowerIsBetter(v, valid, degraded float64) Verdict {
	switch {
	case v <= valid:
		return Valid
	case v <= degraded:
		return Degraded
	}
	return Invalid
}

func higherIsBetter(v, valid, degraded float64) Verdict {
	switch {
	case v >= valid:
		return Valid
	case v >= degraded:
		return Degraded
	}
	return Invalid
}
