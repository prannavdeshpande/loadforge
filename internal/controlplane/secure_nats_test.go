package controlplane

import (
	"context"
	"testing"
	"time"

	"github.com/loadforge/loadforge/internal/natsconn"
	"github.com/loadforge/loadforge/internal/natstest"
	"github.com/loadforge/loadforge/internal/runstate"
)

// A whole run, RATE included, over the shipped nats.conf: TLS, NKeys and
// each side's least-privilege permissions are enough for every message the
// protocol sends, and no connection asked for anything it was refused.
func TestRunOverSecuredNATS(t *testing.T) {
	h := newHarness(t, harnessOpts{nats: natstest.StartSecure(t)})
	id := h.create(func(r *RunRequest) { r.DurationMS = 2000 })
	h.waitState(id, runstate.Running, 10*time.Second)
	if _, err := h.c.RequestRate(context.Background(), id, RateRequest{RatePerWorker: 30}); err != nil {
		t.Fatal(err)
	}
	run := h.waitTerminal(id, 15*time.Second)
	if run.State != runstate.Completed {
		t.Fatalf("state %s, reason %q", run.State, lastReason(h.events(id)))
	}
	if _, types := commands(h.events(id)); len(types) != 4 || types[2] != "RATE" {
		t.Errorf("commands %v, want PREPARE START RATE STOP", types)
	}
	for wid, w := range h.workerRows(id) {
		if w.ClockOffsetNS == nil {
			t.Errorf("worker %s: clock probes did not get through", wid)
		}
		if err := natsconn.CheckPermissions(h.wconns[wid]); err != nil {
			t.Errorf("worker %s: %v", wid, err)
		}
	}
	if err := natsconn.CheckPermissions(h.nc); err != nil {
		t.Errorf("controller: %v", err)
	}
}
