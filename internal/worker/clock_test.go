package worker

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/transport"
)

// skewClock is a wall clock running skew ahead of this host's; the test
// can move it, as a stepped clock would.
type skewClock struct{ skew atomic.Int64 }

func (c *skewClock) now() time.Time { return time.Now().Add(time.Duration(c.skew.Load())) }

// probe sends one clock probe and returns the reply, the wall time it was
// sent and the round trip, or ok=false if no reply came.
func (h *harness) probe(runID string, seq uint64) (rep transport.ClockReply, sent time.Time, rtt time.Duration, ok bool) {
	h.t.Helper()
	b, _ := json.Marshal(transport.ClockProbe{RunID: runID, ProbeSeq: seq})
	sent = time.Now()
	m, err := h.nc.Request(transport.ClockSubject("w1"), b, silence)
	if err != nil {
		return rep, sent, 0, false
	}
	rtt = time.Since(sent)
	if err := json.Unmarshal(m.Data, &rep); err != nil {
		h.t.Fatal(err)
	}
	return rep, sent.Round(0), rtt, true
}

func TestClockProbeReportsTheWorkersWallClock(t *testing.T) {
	clk := &skewClock{}
	clk.skew.Store(int64(7 * time.Millisecond))
	h := newHarness(t, &memPub{}, func(c *Config) { c.Now = clk.now })

	if _, _, _, ok := h.probe("run-1", 1); ok {
		t.Fatal("answered a probe for a run it has not prepared")
	}
	expectStatus(t, h.send(h.prepare("run-1", 1, 1)), transport.StatusReady)
	stop := h.heartbeats("run-1", 1) // the unanswered probes below outlast the dead-man timeout
	defer stop()

	rep, sent, rtt, ok := h.probe("run-1", 1)
	if !ok {
		t.Fatal("no reply to a probe for the prepared run")
	}
	if err := rep.Answers("w1", transport.ClockProbe{RunID: "run-1", ProbeSeq: 1}); err != nil {
		t.Fatal(err)
	}
	// recv_at − sent is the skew plus the one-way trip, which is within
	// the round trip.
	got := rep.RecvAt.Sub(sent)
	if got < 7*time.Millisecond || got > 7*time.Millisecond+rtt || rep.HoldNS < 0 || time.Duration(rep.HoldNS) > rtt {
		t.Errorf("recv_at − sent = %v, hold %v, round trip %v: want 7ms + at most the round trip", got, time.Duration(rep.HoldNS), rtt)
	}

	for name, p := range map[string]transport.ClockProbe{"other run": {RunID: "run-2", ProbeSeq: 1}, "no seq": {RunID: "run-1"}} {
		if _, _, _, ok := h.probe(p.RunID, p.ProbeSeq); ok {
			t.Errorf("%s: answered", name)
		}
	}

	expectStatus(t, h.send(cmd(transport.CmdStart, "run-1", 2, 1)), transport.StatusArmed)
	if _, _, _, ok := h.probe("run-1", 2); ok {
		t.Error("answered a probe after START")
	}
}

func TestStartAckReportsTheClockStepSinceTheFirstProbe(t *testing.T) {
	clk := &skewClock{}
	h := newHarness(t, &memPub{}, func(c *Config) { c.Now = clk.now })
	expectStatus(t, h.send(h.prepare("run-1", 1, 1)), transport.StatusReady)
	for seq := uint64(1); seq <= 3; seq++ {
		if _, _, _, ok := h.probe("run-1", seq); !ok {
			t.Fatalf("probe %d unanswered", seq)
		}
		if seq == 1 {
			clk.skew.Store(int64(40 * time.Millisecond)) // stepped after the first probe
		}
	}
	start := cmd(transport.CmdStart, "run-1", 2, 1)
	start.Start.StartAt = time.Now().Add(300 * time.Millisecond)
	a := h.send(start)
	expectStatus(t, a, transport.StatusArmed)
	if a.ClockStepNS == nil {
		t.Fatal("armed ack without clock_step_ns after a probe")
	}
	// The step is measured from the first probe, so a later probe does
	// not hide it.
	if step := time.Duration(*a.ClockStepNS); step < 39*time.Millisecond || step > 41*time.Millisecond {
		t.Errorf("clock step %v, want 40ms", step)
	}
}

func TestStartWithoutAProbeReportsNoClockStep(t *testing.T) {
	h := newHarness(t, &memPub{})
	expectStatus(t, h.send(h.prepare("run-1", 1, 1)), transport.StatusReady)
	a := h.send(cmd(transport.CmdStart, "run-1", 2, 1))
	expectStatus(t, a, transport.StatusArmed)
	if a.ClockStepNS != nil {
		t.Errorf("clock step %d reported without a probe", *a.ClockStepNS)
	}
}

// start_at is read on the worker's own wall clock: a worker running ahead
// sees it sooner, which is exactly the misalignment the offset spread
// measures.
func TestStartAtIsReadOnTheWorkersClock(t *testing.T) {
	clk := &skewClock{}
	clk.skew.Store(int64(time.Second))
	h := newHarness(t, &memPub{}, func(c *Config) { c.Now = clk.now })
	expectStatus(t, h.send(h.prepare("run-1", 1, 1)), transport.StatusReady)
	start := cmd(transport.CmdStart, "run-1", 2, 1)
	start.Start.StartAt = time.Now().Add(500 * time.Millisecond) // already past on the worker's clock
	expectStatus(t, h.send(start), transport.StatusNack)
}

func TestNoClockProbesLeavesProbesUnanswered(t *testing.T) {
	h := newHarness(t, &memPub{}, func(c *Config) { c.NoClockProbes = true })
	expectStatus(t, h.send(h.prepare("run-1", 1, 1)), transport.StatusReady)
	if _, _, _, ok := h.probe("run-1", 1); ok {
		t.Error("answered with NoClockProbes")
	}
}
