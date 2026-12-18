package transport

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"time"
)

// NATS subjects (design.md §6.1).
const (
	// CmdSubjectAll matches every run's command subject. Workers subscribe
	// to it and act only on runs whose PREPARE lists them.
	CmdSubjectAll = "lf.run.*.cmd"
)

// CmdSubject is where the controller sends commands for a run.
func CmdSubject(runID string) string { return "lf.run." + runID + ".cmd" }

// RunHeartbeatSubject is where the controller publishes its heartbeat.
func RunHeartbeatSubject(runID string) string { return "lf.run." + runID + ".hb" }

// WorkerHeartbeatSubject is where a worker publishes its liveness.
func WorkerHeartbeatSubject(workerID string) string { return "lf.worker." + workerID + ".hb" }

// ClockSubject is where the controller probes a worker's clock
// (request/reply, design.md §6.1).
func ClockSubject(workerID string) string { return "lf.worker." + workerID + ".clock" }

// IDs appear in NATS subjects and in the Kafka key "{run_id}:{worker_id}",
// so they exclude '.', '*', '>', ':' and whitespace.
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidateID checks a run or worker ID.
func ValidateID(field, id string) error {
	if !idPattern.MatchString(id) {
		return fmt.Errorf("transport: %s %q must be 1-64 characters of [A-Za-z0-9_-]", field, id)
	}
	return nil
}

// CmdType is a control command (design.md §6.2). There is no ABORT: the
// controller aborts a run by sending STOP and recording the abort itself.
type CmdType string

const (
	CmdPrepare CmdType = "PREPARE"
	CmdStart   CmdType = "START"
	CmdRate    CmdType = "RATE"
	CmdStop    CmdType = "STOP"
)

// Command is a controller request. Exactly the payload matching Type is set.
// Deadline, StartAt and EffectiveAt are wall-clock instants; a worker turns
// them into monotonic deadlines on receipt.
type Command struct {
	Type       CmdType   `json:"type"`
	RunID      string    `json:"run_id"`
	CmdSeq     uint64    `json:"cmd_seq"`     // from 1, increasing per run
	FenceToken uint64    `json:"fence_token"` // from Postgres fence_seq
	Deadline   time.Time `json:"deadline"`

	Prepare *Prepare `json:"prepare,omitempty"`
	Start   *Start   `json:"start,omitempty"`
	Rate    *Rate    `json:"rate,omitempty"`
}

// Prepare is the run configuration. Workers lists every worker in the run;
// a worker not listed does not reply to any of the run's commands.
type Prepare struct {
	Workers []string `json:"workers"`

	Method    string `json:"method"`
	TargetURL string `json:"target_url"`
	// Headers are sent with every request; a "Host" header sets the
	// request's Host. Body, if set, is sent with every request and needs a
	// Content-Type header. Bounds and rules: request.go, design.md §6.1.
	Headers map[string]string `json:"headers,omitempty"`
	Body    []byte            `json:"body,omitempty"`
	// Redacted marks a stored copy whose sensitive header values were
	// replaced (Prepare.Redact). Such a copy is never valid as a command,
	// so a config read back from Postgres cannot be sent to workers.
	Redacted bool `json:"redacted,omitempty"`

	Rate             float64 `json:"rate"` // per worker, requests per second
	DurationMS       int64   `json:"duration_ms"`
	MaxInFlight      int     `json:"max_in_flight"`
	QueueDepth       int     `json:"queue_depth"`
	RequestTimeoutMS int64   `json:"request_timeout_ms"`
	DrainTimeoutMS   int64   `json:"drain_timeout_ms"`
}

// Lists reports whether workerID is a member of the run.
func (p *Prepare) Lists(workerID string) bool {
	for _, w := range p.Workers {
		if w == workerID {
			return true
		}
	}
	return false
}

// Start arms the barrier: every worker uses StartAt as t0.
type Start struct {
	StartAt time.Time `json:"start_at"`
}

// Rate restarts the schedule at EffectiveAt with a new per-worker rate:
// requests intended before it keep their times, and from it the schedule is
// EffectiveAt + j/Rate (design.md §4.2, §6.1).
type Rate struct {
	Rate        float64   `json:"rate"`
	EffectiveAt time.Time `json:"effective_at"`
}

// Validate checks the envelope and the payload's shape. Whether a worker
// can run the configuration is decided by the worker (engine limits, rate
// cap) and reported in a NACK.
func (c *Command) Validate() error {
	if err := ValidateID("run_id", c.RunID); err != nil {
		return err
	}
	switch {
	case c.CmdSeq == 0:
		return errors.New("transport: cmd_seq is missing")
	case c.FenceToken == 0:
		return errors.New("transport: fence_token is missing")
	case c.Deadline.IsZero():
		return errors.New("transport: deadline is missing")
	}
	payloads := 0
	for _, set := range []bool{c.Prepare != nil, c.Start != nil, c.Rate != nil} {
		if set {
			payloads++
		}
	}
	want := 1
	if c.Type == CmdStop {
		want = 0
	}
	if payloads != want {
		return fmt.Errorf("transport: %s carries %d payloads, want %d", c.Type, payloads, want)
	}
	switch c.Type {
	case CmdPrepare:
		if c.Prepare == nil {
			return errors.New("transport: PREPARE without its payload")
		}
		return c.Prepare.validate()
	case CmdStart:
		if c.Start == nil || c.Start.StartAt.IsZero() {
			return errors.New("transport: START without start_at")
		}
	case CmdRate:
		if c.Rate == nil || c.Rate.EffectiveAt.IsZero() || !positive(c.Rate.Rate) {
			return errors.New("transport: RATE needs a positive rate and effective_at")
		}
	case CmdStop:
	default:
		return fmt.Errorf("transport: unknown command type %q", c.Type)
	}
	return nil
}

func (p *Prepare) validate() error {
	if len(p.Workers) == 0 {
		return errors.New("transport: PREPARE lists no workers")
	}
	seen := make(map[string]bool, len(p.Workers))
	for _, w := range p.Workers {
		if err := ValidateID("worker_id", w); err != nil {
			return err
		}
		if seen[w] {
			return fmt.Errorf("transport: PREPARE lists worker %q twice", w)
		}
		seen[w] = true
	}
	if p.Redacted {
		return errors.New("transport: PREPARE carries a redacted config; a stored config is never sent")
	}
	if p.Method == "" {
		return errors.New("transport: PREPARE without method")
	}
	if err := p.validateRequest(); err != nil {
		return err
	}
	u, err := url.Parse(p.TargetURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("transport: target_url %q must be an absolute http(s) URL", p.TargetURL)
	}
	if !positive(p.Rate) {
		return fmt.Errorf("transport: rate %v must be a positive finite number", p.Rate)
	}
	if p.DurationMS <= 0 || p.RequestTimeoutMS <= 0 || p.DrainTimeoutMS <= 0 {
		return errors.New("transport: duration_ms, request_timeout_ms and drain_timeout_ms must be positive")
	}
	return nil
}

func positive(f float64) bool { return f > 0 && !math.IsInf(f, 0) && !math.IsNaN(f) }

// AckStatus is a worker's answer to a command.
type AckStatus string

const (
	StatusReady     AckStatus = "ready"     // PREPARE accepted
	StatusArmed     AckStatus = "armed"     // START accepted; t0 = start_at
	StatusScheduled AckStatus = "scheduled" // RATE accepted; the new rate starts at effective_at
	StatusStopped   AckStatus = "stopped"   // STOP done; FinalSeq is set
	StatusNack      AckStatus = "nack"      // refused; Detail says why
)

// Ack is a worker's reply to a command.
type Ack struct {
	WorkerID string    `json:"worker_id"`
	RunID    string    `json:"run_id"`
	CmdSeq   uint64    `json:"cmd_seq"`
	Status   AckStatus `json:"status"`
	Detail   string    `json:"detail,omitempty"`

	// PREPARE only. null means unmeasured; the verdict engine must not
	// treat an unmeasured signal as VALID.
	CapacityRPS *float64 `json:"capacity_rps"`
	// PREPARE only: the CPU evidence of the calibration profile the worker
	// loaded, from which the verdict engine derives the worker's CPU bounds
	// (design.md §5, §9). null means uncalibrated: the default bounds apply.
	Calibration *Calibration `json:"calibration"`
	// PREPARE (ready) only: Prepare.RequestDigest of the request the worker
	// loaded. The controller aborts the run if a ready ack's digest is
	// missing or differs from its own (design.md §6.1).
	RequestDigest string `json:"request_digest,omitempty"`

	// START (armed) only: how far the worker's wall clock moved against its
	// monotonic clock between the first clock probe it answered for the run
	// and this START. The controller widens the worker's offset error bound
	// by it. Absent when the worker answered no probe for the run.
	ClockStepNS *int64 `json:"clock_step_ns,omitempty"`

	// STOP only: the seq of the final snapshot, so the aggregator knows
	// when the worker's stream is complete.
	FinalSeq *uint64 `json:"final_seq,omitempty"`
}

// Calibration identifies the calibration profile a worker loaded and
// carries the CPU evidence its ramp measured (design.md §9). MeasuredAt is a
// wall-clock label identifying the profile; nothing subtracts it.
type Calibration struct {
	HostClass  string    `json:"host_class"`
	MeasuredAt time.Time `json:"measured_at"`
	// PassPct is the process CPU percent of the capacity step: the last
	// step that stayed within every VALID bound.
	PassPct float64 `json:"pass_pct"`
	// StrainPct is the process CPU percent of the first failing step, set
	// only when that step broke the dispatch-lag or drop bound: the CPU at
	// which the host's scheduler was seen to fall behind. nil when the ramp
	// stopped on the CPU bound, never failed, or the step released nothing.
	StrainPct *float64 `json:"strain_pct,omitempty"`
	// Lag is the profile's dispatch-lag evidence, from which the verdict
	// engine derives the worker's dispatch-lag bounds (design.md §5, §9).
	// nil from a worker that predates it: the default lag bounds apply.
	Lag *LagCalibration `json:"lag,omitempty"`
}

// MaxLagUS is the largest dispatch lag a histogram records (60s, CLAUDE.md
// rule 2). Calibration lag evidence above it cannot have been measured.
const MaxLagUS = 60_000_000

// LagCalibration is the dispatch-lag evidence of a calibration profile, in
// microseconds: the jitter baseline (the idle scheduler at a low rate) and
// the dispatch-lag p99 of the capacity step (the highest rate the worker
// accepts).
type LagCalibration struct {
	JitterP50US  int64 `json:"jitter_p50_us"`
	JitterP99US  int64 `json:"jitter_p99_us"`
	JitterP999US int64 `json:"jitter_p999_us"`
	JitterMaxUS  int64 `json:"jitter_max_us"`
	PassP99US    int64 `json:"pass_p99_us"`
}

// Validate checks that every value is a lag a histogram could hold and
// that the jitter percentiles are ordered.
func (l *LagCalibration) Validate() error {
	for _, v := range []int64{l.JitterP50US, l.JitterP99US, l.JitterP999US, l.JitterMaxUS, l.PassP99US} {
		if v < 0 || v > MaxLagUS {
			return fmt.Errorf("transport: calibration lag %dµs outside [0, %dµs]", v, MaxLagUS)
		}
	}
	if l.JitterP50US > l.JitterP99US || l.JitterP99US > l.JitterP999US || l.JitterP999US > l.JitterMaxUS {
		return fmt.Errorf("transport: calibration jitter p50 %d ≤ p99 %d ≤ p999 %d ≤ max %d does not hold",
			l.JitterP50US, l.JitterP99US, l.JitterP999US, l.JitterMaxUS)
	}
	return nil
}

// Validate checks a calibration's shape.
func (c *Calibration) Validate() error {
	if err := ValidateID("host_class", c.HostClass); err != nil {
		return err
	}
	if c.MeasuredAt.IsZero() {
		return errors.New("transport: calibration without measured_at")
	}
	if !nonNegative(c.PassPct) {
		return fmt.Errorf("transport: calibration pass_pct %v must be a non-negative finite number", c.PassPct)
	}
	if c.StrainPct != nil && !nonNegative(*c.StrainPct) {
		return fmt.Errorf("transport: calibration strain_pct %v must be a non-negative finite number", *c.StrainPct)
	}
	if c.Lag != nil {
		return c.Lag.Validate()
	}
	return nil
}

func nonNegative(f float64) bool { return f >= 0 && !math.IsInf(f, 0) && !math.IsNaN(f) }

// Heartbeat is the controller's keep-alive for a run (design.md §6.3).
type Heartbeat struct {
	RunID      string `json:"run_id"`
	FenceToken uint64 `json:"fence_token"`
}

// WorkerHeartbeat is a worker's liveness signal. RunID is empty when idle.
type WorkerHeartbeat struct {
	WorkerID string `json:"worker_id"`
	RunID    string `json:"run_id,omitempty"`
}

// ClockProbe asks a prepared worker for its wall clock (design.md §6.1).
// ProbeSeq numbers the probes of one run per worker, from 1, so a late
// reply is never paired with a later probe.
type ClockProbe struct {
	RunID    string `json:"run_id"`
	ProbeSeq uint64 `json:"probe_seq"`
}

// Validate checks a probe.
func (p *ClockProbe) Validate() error {
	if err := ValidateID("run_id", p.RunID); err != nil {
		return err
	}
	if p.ProbeSeq == 0 {
		return errors.New("transport: clock probe without probe_seq")
	}
	return nil
}

// ClockReply answers a ClockProbe. RecvAt is the worker's wall clock when
// the probe arrived; HoldNS is the time from then until the reply was
// sent, on the worker's monotonic clock, so the controller can take it out
// of the round trip.
type ClockReply struct {
	WorkerID string    `json:"worker_id"`
	RunID    string    `json:"run_id"`
	ProbeSeq uint64    `json:"probe_seq"`
	RecvAt   time.Time `json:"recv_at"`
	HoldNS   int64     `json:"hold_ns"`
}

// Answers reports whether r is a well-formed reply from workerID to p.
func (r *ClockReply) Answers(workerID string, p ClockProbe) error {
	switch {
	case r.WorkerID != workerID || r.RunID != p.RunID || r.ProbeSeq != p.ProbeSeq:
		return fmt.Errorf("transport: clock reply %s/%s#%d does not answer %s/%s#%d",
			r.WorkerID, r.RunID, r.ProbeSeq, workerID, p.RunID, p.ProbeSeq)
	case r.RecvAt.IsZero():
		return errors.New("transport: clock reply without recv_at")
	case r.HoldNS < 0:
		return fmt.Errorf("transport: clock reply hold_ns %d is negative", r.HoldNS)
	}
	return nil
}
