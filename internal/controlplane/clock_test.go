package controlplane

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/loadforge/loadforge/internal/transport"
)

var probeSent = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// exchange simulates one probe: the worker's clock is offset ahead of the
// controller's, the probe takes fwd to arrive, the worker holds it for
// hold, and the reply takes back to return.
func exchange(offset, fwd, hold, back time.Duration) (clockSample, bool) {
	return sampleOf(probeSent, fwd+hold+back, transport.ClockReply{RecvAt: probeSent.Add(offset + fwd), HoldNS: int64(hold)})
}

// Whatever the split of the round trip between the two directions, and
// however long the worker held the probe, the true offset is within the
// estimate's error bound, and the bound is half the round trip.
func TestClockSampleBoundsTheTrueOffset(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: seeded on purpose, so a failure reproduces
	for range 10_000 {
		offset := time.Duration(rng.Int64N(int64(time.Second))) - 500*time.Millisecond
		fwd := time.Duration(rng.Int64N(int64(20 * time.Millisecond)))
		back := time.Duration(rng.Int64N(int64(20 * time.Millisecond)))
		if rng.IntN(4) == 0 {
			back = 0 // all one way
		}
		hold := time.Duration(rng.Int64N(int64(5 * time.Second))) // a GC pause, a busy worker
		s, ok := exchange(offset, fwd, hold, back)
		if !ok {
			t.Fatalf("offset %v fwd %v hold %v back %v: unusable", offset, fwd, hold, back)
		}
		if s.rtt != fwd+back {
			t.Fatalf("rtt %v, want %v: the hold must not count", s.rtt, fwd+back)
		}
		if d := s.offset - offset; d > s.errBound() || -d > s.errBound() {
			t.Fatalf("offset %v fwd %v back %v: estimate %v ± %v misses it", offset, fwd, back, s.offset, s.errBound())
		}
	}
}

func TestClockSampleRejectsAHoldLongerThanTheRoundTrip(t *testing.T) {
	if _, ok := sampleOf(probeSent, time.Millisecond, transport.ClockReply{RecvAt: probeSent, HoldNS: int64(2 * time.Millisecond)}); ok {
		t.Error("accepted a hold longer than the round trip")
	}
}

func TestClockResultKeepsTheTightestSampleAndWidensByTheStep(t *testing.T) {
	var r clockResult
	r.sent, r.answered = 3, 3
	for _, ex := range []struct{ fwd, back time.Duration }{
		{3 * time.Millisecond, 100 * time.Microsecond}, // asymmetric: estimate off by ~1.45ms
		{100 * time.Microsecond, 100 * time.Microsecond},
		{2 * time.Millisecond, 2 * time.Millisecond},
	} {
		s, _ := exchange(5*time.Millisecond, ex.fwd, 0, ex.back)
		r.add(s)
	}
	if r.best.rtt != 200*time.Microsecond || r.best.offset != 5*time.Millisecond {
		t.Fatalf("best %+v, want the 200µs round trip", *r.best)
	}
	step := int64(-3 * time.Millisecond)
	off, detail := r.offset(&step)
	if off == nil || off.OffsetNS != int64(5*time.Millisecond) || off.ErrNS != int64(100*time.Microsecond+3*time.Millisecond) {
		t.Errorf("offset %+v (%s), want 5ms ± (100µs + |−3ms|)", off, detail)
	}

	for name, c := range map[string]struct {
		r    clockResult
		step *int64
	}{
		"no usable reply": {clockResult{sent: 8}, &step},
		"no START step":   {r, nil},
	} {
		if off, detail := c.r.offset(c.step); off != nil {
			t.Errorf("%s: measured %+v", name, off)
		} else {
			var d map[string]any
			if json.Unmarshal(detail, &d) != nil || d["unmeasured"] == nil {
				t.Errorf("%s: detail %s does not say why it is unmeasured", name, detail)
			}
		}
	}
}

// probeClocks against responders on a real NATS server: a worker running
// 40ms ahead, a worker that does not answer, and one that answers for the
// wrong probe (a late reply), which must never be paired with a probe.
func TestProbeClocks(t *testing.T) {
	nc, err := nats.Connect(startNATS(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	respond := func(id string, skew time.Duration, seqDelta uint64) {
		_, err := nc.Subscribe(transport.ClockSubject(id), func(m *nats.Msg) {
			var p transport.ClockProbe
			_ = json.Unmarshal(m.Data, &p)
			b, _ := json.Marshal(transport.ClockReply{WorkerID: id, RunID: p.RunID, ProbeSeq: p.ProbeSeq + seqDelta,
				RecvAt: time.Now().Add(skew).Round(0)})
			_ = m.Respond(b)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	respond("ahead", 40*time.Millisecond, 0)
	respond("late", 0, 1)
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	got := probeClocks(context.Background(), nc, cfg, "run-1", []string{"ahead", "silent", "late"})

	a := got["ahead"]
	if a.sent != cfg.ClockProbes || a.answered != cfg.ClockProbes || a.best == nil {
		t.Fatalf("ahead: %+v", a)
	}
	if d := a.best.offset - 40*time.Millisecond; d > a.best.errBound() || -d > a.best.errBound() {
		t.Errorf("ahead: %v ± %v, want 40ms within the bound", a.best.offset, a.best.errBound())
	}
	for _, id := range []string{"silent", "late"} {
		if r := got[id]; r.sent != cfg.ClockProbes || r.answered != 0 || r.best != nil {
			t.Errorf("%s: %+v, want every probe sent and none answered", id, r)
		}
	}
}
