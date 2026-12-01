package controlplane

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/loadforge/loadforge/internal/store"
	"github.com/loadforge/loadforge/internal/transport"
)

// Clock offsets (design.md §6.1). After every worker has acked PREPARE,
// the controller sends each one ClockProbes probes on lf.worker.<id>.clock.
// A probe's reply carries the worker's wall clock at receipt (recv_at) and
// how long the worker held it (hold). With the probe sent at wall time
// sent and answered after elapsed on the controller's monotonic clock:
//
//	rtt    = elapsed − hold
//	offset = recv_at − sent − rtt/2
//
// Whatever split of rtt between the two directions, the true offset is
// within offset ± ⌈rtt/2⌉. Only sent and recv_at are wall-clock readings;
// every duration is monotonic, so a wall-clock step on either side during
// a probe cannot distort it. The sample with the smallest rtt is kept,
// which bounds the asymmetry best. A worker's error bound is then widened
// by the wall-clock step it reports in its START ack.

// clockSample is one probe's estimate.
type clockSample struct {
	offset time.Duration // worker wall clock − controller wall clock
	rtt    time.Duration // round trip less the worker's hold
}

// errBound is the most the true offset can differ from s.offset.
func (s clockSample) errBound() time.Duration { return s.rtt - s.rtt/2 }

// sampleOf estimates the offset from one reply. sentWall is the
// controller's wall clock when the probe was sent and elapsed the round
// trip on its monotonic clock. A reply claiming to have held the probe
// longer than the round trip is unusable.
func sampleOf(sentWall time.Time, elapsed time.Duration, r transport.ClockReply) (clockSample, bool) {
	rtt := elapsed - time.Duration(r.HoldNS)
	if rtt < 0 || r.HoldNS < 0 {
		return clockSample{}, false
	}
	return clockSample{offset: r.RecvAt.Sub(sentWall) - rtt/2, rtt: rtt}, true
}

// clockResult is one worker's probing.
type clockResult struct {
	sent, answered int
	best           *clockSample // smallest rtt; nil if no usable reply
}

func (r *clockResult) add(s clockSample) {
	if r.best == nil || s.rtt < r.best.rtt {
		r.best = &s
	}
}

// offset turns the probing and the worker's START clock step into the
// stored offset, or nil (unmeasured), with the clock_offset event detail.
func (r clockResult) offset(step *int64) (*store.ClockOffset, json.RawMessage) {
	detail := map[string]any{"probes": r.sent, "answered": r.answered}
	if step != nil {
		detail["step_ns"] = *step
	}
	switch {
	case r.best == nil:
		detail["unmeasured"] = "no usable reply to a clock probe"
	case step == nil:
		detail["unmeasured"] = "START ack carried no clock_step_ns"
	default:
		s := *step
		if s < 0 {
			s = -s
		}
		off := &store.ClockOffset{OffsetNS: int64(r.best.offset), ErrNS: int64(r.best.errBound()) + s}
		detail["rtt_ns"], detail["offset_ns"], detail["err_ns"] = int64(r.best.rtt), off.OffsetNS, off.ErrNS
		return off, mustJSON(detail)
	}
	return nil, mustJSON(detail)
}

// probeClocks probes every member at once and returns each one's result.
// A worker that does not answer is unmeasured, not a failed run: this is a
// measurement, not a command (design.md §6.1).
func probeClocks(ctx context.Context, nc *nats.Conn, cfg Config, runID string, members []string) map[string]clockResult {
	out := make(map[string]clockResult, len(members))
	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for _, m := range members {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := probeWorker(ctx, nc, cfg, runID, m)
			mu.Lock()
			out[m] = r
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

func probeWorker(ctx context.Context, nc *nats.Conn, cfg Config, runID, workerID string) clockResult {
	var res clockResult
	subject := transport.ClockSubject(workerID)
	for i := range cfg.ClockProbes {
		seq := uint64(i) + 1 //nolint:gosec // G115: i is a non-negative loop index
		if seq > 1 {
			t := time.NewTimer(cfg.ClockProbeInterval)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return res
			}
		}
		p := transport.ClockProbe{RunID: runID, ProbeSeq: seq}
		data, err := json.Marshal(p)
		if err != nil {
			return res
		}
		pctx, cancel := context.WithTimeout(ctx, cfg.ClockProbeTimeout)
		sent := time.Now() // one reading: wall clock for the estimate, monotonic for the round trip
		msg, err := nc.RequestWithContext(pctx, subject, data)
		elapsed := time.Since(sent)
		cancel()
		res.sent++
		if err != nil {
			continue
		}
		var rep transport.ClockReply
		if err := json.Unmarshal(msg.Data, &rep); err != nil {
			log.Printf("controlplane: run %s: undecodable clock reply from %s: %v", runID, workerID, err)
			continue
		}
		if err := rep.Answers(workerID, p); err != nil {
			log.Printf("controlplane: run %s: %v", runID, err)
			continue
		}
		res.answered++
		if s, ok := sampleOf(sent.Round(0), elapsed, rep); ok {
			res.add(s)
		}
	}
	return res
}

// recordClocks stores every member's clock offset once START has been
// acked, so each estimate includes the step its worker reported then.
func (d *driver) recordClocks(ctx context.Context) error {
	for _, m := range d.members {
		off, detail := d.clocks[m].offset(d.clockSteps[m])
		if off == nil {
			log.Printf("controlplane: run %s: worker %s clock offset unmeasured: %s", d.runID, m, detail)
		}
		if err := d.write(ctx, func(ctx context.Context) error {
			return d.c.st.RecordClockOffset(ctx, d.runID, d.fence, m, off, detail)
		}); err != nil {
			return err
		}
	}
	return nil
}
