package transport

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func validPrepare() Command {
	return Command{
		Type: CmdPrepare, RunID: "run-1", CmdSeq: 1, FenceToken: 7,
		Deadline: time.Date(2026, 11, 4, 12, 0, 5, 0, time.UTC),
		Prepare: &Prepare{
			Workers: []string{"w1", "w2"},
			Method:  "GET", TargetURL: "http://target:8080/x",
			Rate: 500, DurationMS: 60_000, MaxInFlight: 100, QueueDepth: 1000,
			RequestTimeoutMS: 5000, DrainTimeoutMS: 10_000,
		},
	}
}

func TestCommandJSONRoundTrip(t *testing.T) {
	start := validPrepare()
	start.Type, start.CmdSeq, start.Prepare = CmdStart, 2, nil
	start.Start = &Start{StartAt: time.Date(2026, 11, 4, 12, 0, 7, 0, time.UTC)}
	stop := validPrepare()
	stop.Type, stop.CmdSeq, stop.Prepare = CmdStop, 3, nil

	for _, want := range []Command{validPrepare(), start, stop} {
		b, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		var got Command
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if err := got.Validate(); err != nil {
			t.Errorf("%s: valid command rejected after round trip: %v", want.Type, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v, want %+v", want.Type, got, want)
		}
	}
}

func TestCommandValidateRejects(t *testing.T) {
	for name, mut := range map[string]func(*Command){
		"run id with dot":      func(c *Command) { c.RunID = "a.b" },
		"run id wildcard":      func(c *Command) { c.RunID = "*" },
		"empty run id":         func(c *Command) { c.RunID = "" },
		"no cmd_seq":           func(c *Command) { c.CmdSeq = 0 },
		"no fence":             func(c *Command) { c.FenceToken = 0 },
		"no deadline":          func(c *Command) { c.Deadline = time.Time{} },
		"unknown type":         func(c *Command) { c.Type = "ABORT" },
		"no payload":           func(c *Command) { c.Prepare = nil },
		"two payloads":         func(c *Command) { c.Start = &Start{StartAt: c.Deadline} },
		"stop with payload":    func(c *Command) { c.Type = CmdStop },
		"no workers":           func(c *Command) { c.Prepare.Workers = nil },
		"duplicate worker":     func(c *Command) { c.Prepare.Workers = []string{"w1", "w1"} },
		"bad worker id":        func(c *Command) { c.Prepare.Workers = []string{"w:1"} },
		"no method":            func(c *Command) { c.Prepare.Method = "" },
		"relative url":         func(c *Command) { c.Prepare.TargetURL = "/x" },
		"non-http url":         func(c *Command) { c.Prepare.TargetURL = "ftp://h/x" },
		"zero rate":            func(c *Command) { c.Prepare.Rate = 0 },
		"NaN rate":             func(c *Command) { c.Prepare.Rate = math.NaN() },
		"no duration":          func(c *Command) { c.Prepare.DurationMS = 0 },
		"no request timeout":   func(c *Command) { c.Prepare.RequestTimeoutMS = 0 },
		"start without at":     func(c *Command) { c.Type, c.Prepare, c.Start = CmdStart, nil, &Start{} },
		"rate without payload": func(c *Command) { c.Type, c.Prepare, c.Rate = CmdRate, nil, &Rate{Rate: 1} },
	} {
		c := validPrepare()
		mut(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPrepareAckReportsUnmeasuredAsNull(t *testing.T) {
	b, err := json.Marshal(Ack{WorkerID: "w1", RunID: "run-1", CmdSeq: 1, Status: StatusReady})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"capacity_rps":null`) {
		t.Errorf("ack %s lacks capacity_rps: an unmeasured signal must be explicit", b)
	}
	// The clock offset is measured by probes, not reported in the ack.
	if strings.Contains(string(b), "clock_") {
		t.Errorf("ack %s carries a clock field", b)
	}
}

func TestClockProbeAndReply(t *testing.T) {
	p := ClockProbe{RunID: "run-1", ProbeSeq: 3}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]ClockProbe{"no seq": {RunID: "run-1"}, "bad run": {RunID: "a.b", ProbeSeq: 1}} {
		if bad.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	at := time.Date(2026, 12, 1, 9, 0, 0, 123456789, time.UTC)
	good := ClockReply{WorkerID: "w1", RunID: "run-1", ProbeSeq: 3, RecvAt: at, HoldNS: 1500}
	b, err := json.Marshal(good)
	if err != nil {
		t.Fatal(err)
	}
	var got ClockReply
	if err := json.Unmarshal(b, &got); err != nil || !got.RecvAt.Equal(at) || got.Answers("w1", p) != nil {
		t.Fatalf("round trip %+v, %v: nanoseconds must survive", got, err)
	}
	for name, mut := range map[string]func(*ClockReply){
		"other worker":  func(r *ClockReply) { r.WorkerID = "w2" },
		"other run":     func(r *ClockReply) { r.RunID = "run-2" },
		"earlier probe": func(r *ClockReply) { r.ProbeSeq = 2 },
		"no recv_at":    func(r *ClockReply) { r.RecvAt = time.Time{} },
		"negative hold": func(r *ClockReply) { r.HoldNS = -1 },
	} {
		r := good
		mut(&r)
		if r.Answers("w1", p) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSubjects(t *testing.T) {
	for got, want := range map[string]string{
		CmdSubject("r1"):             "lf.run.r1.cmd",
		RunHeartbeatSubject("r1"):    "lf.run.r1.hb",
		WorkerHeartbeatSubject("w1"): "lf.worker.w1.hb",
		ClockSubject("w1"):           "lf.worker.w1.clock",
	} {
		if got != want {
			t.Errorf("subject %q, want %q", got, want)
		}
	}
}

// An uncalibrated worker's PREPARE ack says so explicitly; a calibrated
// one's evidence survives the round trip.
func TestAckCalibrationRoundTrip(t *testing.T) {
	b, err := json.Marshal(Ack{WorkerID: "w1", RunID: "run-1", CmdSeq: 1, Status: StatusReady})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"calibration":null`) {
		t.Errorf("ack %s lacks calibration: uncalibrated must be explicit", b)
	}

	strain := 42.5
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	in := Ack{WorkerID: "w1", RunID: "run-1", CmdSeq: 1, Status: StatusReady,
		Calibration: &Calibration{HostClass: "c6i-2xl", MeasuredAt: at, PassPct: 31.25, StrainPct: &strain,
			Lag: &LagCalibration{JitterP50US: 40, JitterP99US: 90, JitterP999US: 300, JitterMaxUS: 900, PassP99US: 250}}}
	if b, err = json.Marshal(in); err != nil {
		t.Fatal(err)
	}
	var out Ack
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	c := out.Calibration
	if c == nil || c.HostClass != "c6i-2xl" || !c.MeasuredAt.Equal(at) || c.PassPct != 31.25 || c.StrainPct == nil || *c.StrainPct != 42.5 {
		t.Errorf("round trip: %s -> %+v", b, c)
	}
	if l := c.Lag; l == nil || *l != *in.Calibration.Lag {
		t.Errorf("lag evidence round trip: %s -> %+v", b, l)
	}
	if err := c.Validate(); err != nil {
		t.Errorf("valid calibration: %v", err)
	}
}

// An ack from a worker that predates lag evidence decodes with Lag nil, so
// the verdict falls back to the default lag bounds rather than failing.
func TestAckCalibrationWithoutLagEvidence(t *testing.T) {
	var a Ack
	if err := json.Unmarshal([]byte(`{"worker_id":"w1","run_id":"r","cmd_seq":1,"status":"ready","capacity_rps":100,
		"calibration":{"host_class":"c","measured_at":"2026-12-01T10:00:00Z","pass_pct":20}}`), &a); err != nil {
		t.Fatal(err)
	}
	if a.Calibration == nil || a.Calibration.Lag != nil {
		t.Fatalf("calibration %+v", a.Calibration)
	}
	if err := a.Calibration.Validate(); err != nil {
		t.Errorf("calibration without lag evidence: %v", err)
	}
}

func TestCalibrationValidateRejects(t *testing.T) {
	neg, nan := -1.0, math.NaN()
	for name, c := range map[string]Calibration{
		"bad host class":  {HostClass: "a.b", MeasuredAt: time.Now(), PassPct: 10},
		"no measured_at":  {HostClass: "c", PassPct: 10},
		"negative pass":   {HostClass: "c", MeasuredAt: time.Now(), PassPct: -1},
		"NaN pass":        {HostClass: "c", MeasuredAt: time.Now(), PassPct: math.NaN()},
		"infinite pass":   {HostClass: "c", MeasuredAt: time.Now(), PassPct: math.Inf(1)},
		"negative strain": {HostClass: "c", MeasuredAt: time.Now(), PassPct: 10, StrainPct: &neg},
		"NaN strain":      {HostClass: "c", MeasuredAt: time.Now(), PassPct: 10, StrainPct: &nan},
		"negative lag": {HostClass: "c", MeasuredAt: time.Now(), PassPct: 10,
			Lag: &LagCalibration{JitterP50US: 1, JitterP99US: 2, JitterP999US: 3, JitterMaxUS: 4, PassP99US: -1}},
		"lag beyond the histogram": {HostClass: "c", MeasuredAt: time.Now(), PassPct: 10,
			Lag: &LagCalibration{JitterP50US: 1, JitterP99US: 2, JitterP999US: 3, JitterMaxUS: MaxLagUS + 1}},
		"jitter out of order": {HostClass: "c", MeasuredAt: time.Now(), PassPct: 10,
			Lag: &LagCalibration{JitterP50US: 5, JitterP99US: 2, JitterP999US: 3, JitterMaxUS: 4}},
	} {
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
