package worker

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/transport"
)

// A calibrated worker refuses a rate above its capacity, like one above
// its rate cap, and reports the capacity as measured when it accepts.
func TestCalibratedCapacityIsEnforcedAndReported(t *testing.T) {
	h := newHarness(t, &memPub{}, func(c *Config) { c.CapacityRPS = 150 })

	a := h.send(h.prepare("over", 1, 1)) // the harness asks for 200 req/s
	expectStatus(t, a, transport.StatusNack)
	if !strings.Contains(a.Detail, "calibrated capacity of 150") {
		t.Errorf("detail %q", a.Detail)
	}
	if a.CapacityRPS != nil {
		t.Errorf("a NACK reports capacity %v", *a.CapacityRPS)
	}

	a = h.send(h.prepare("at", 1, 1, func(p *transport.Prepare) { p.Rate = 150 }))
	expectStatus(t, a, transport.StatusReady)
	if a.CapacityRPS == nil || *a.CapacityRPS != 150 {
		t.Errorf("ready ack capacity %v, want 150", a.CapacityRPS)
	}
}

func TestNewRejectsAnInvalidCapacity(t *testing.T) {
	nc := startNATS(t)
	for _, c := range []float64{-1, math.NaN(), math.Inf(1)} {
		w, err := New(Config{ID: "w1", RateCap: 100, CapacityRPS: c}, nc, &memPub{})
		if err == nil {
			_ = w.Close(context.Background())
			t.Errorf("capacity %v accepted", c)
		}
	}
}

// A calibrated worker reports its profile's CPU evidence in every PREPARE
// ack, and the ack holds a copy: changing the caller's value afterwards
// changes nothing it reports.
func TestCalibrationEvidenceIsReported(t *testing.T) {
	strain := 55.5
	lag := &transport.LagCalibration{JitterP50US: 20, JitterP99US: 60, JitterP999US: 120, JitterMaxUS: 300, PassP99US: 180}
	c := &transport.Calibration{HostClass: "c6i-2xl", MeasuredAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), PassPct: 30, StrainPct: &strain, Lag: lag}
	h := newHarness(t, &memPub{}, func(cfg *Config) { cfg.CapacityRPS, cfg.Calibration = 500, c })
	strain, c.PassPct, lag.PassP99US = 99, 99, 9999

	a := h.send(h.prepare("r", 1, 1))
	expectStatus(t, a, transport.StatusReady)
	got := a.Calibration
	if got == nil || got.HostClass != "c6i-2xl" || got.PassPct != 30 || got.StrainPct == nil || *got.StrainPct != 55.5 {
		t.Errorf("ready ack calibration %+v", got)
	}
	if got != nil && (got.Lag == nil || got.Lag.PassP99US != 180 || got.Lag.JitterP99US != 60) {
		t.Errorf("ready ack lag evidence %+v", got.Lag)
	}
}

func TestUncalibratedWorkerReportsNoCalibration(t *testing.T) {
	h := newHarness(t, &memPub{})
	a := h.send(h.prepare("r", 1, 1))
	expectStatus(t, a, transport.StatusReady)
	if a.Calibration != nil {
		t.Errorf("uncalibrated worker reports %+v", a.Calibration)
	}
}

func TestNewRejectsInvalidCalibration(t *testing.T) {
	nc := startNATS(t)
	ok := transport.Calibration{HostClass: "c", MeasuredAt: time.Now(), PassPct: 10}
	bad := ok
	bad.PassPct = -1
	badLag := ok
	badLag.Lag = &transport.LagCalibration{JitterP50US: 9, JitterP99US: 1, JitterP999US: 2, JitterMaxUS: 3}
	for name, cfg := range map[string]Config{
		"without capacity": {ID: "w1", RateCap: 100, Calibration: &ok},
		"invalid":          {ID: "w1", RateCap: 100, CapacityRPS: 50, Calibration: &bad},
		"invalid lag":      {ID: "w1", RateCap: 100, CapacityRPS: 50, Calibration: &badLag},
	} {
		w, err := New(cfg, nc, &memPub{})
		if err == nil {
			_ = w.Close(context.Background())
			t.Errorf("%s: accepted", name)
		}
	}
}
