package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/loadforge/loadforge/internal/stubserver"
	"github.com/loadforge/loadforge/internal/timingtest"
)

// The standard coordinated-omission scenario (CLAUDE.md, workflow rule 2):
// 100 req/s for 6s against a 1ms server that freezes for 2s starting 1.5s in.
//
// Requests intended during the stall, t_i ∈ [1.5s, 3.5s), all complete at
// ~3.5s, so their true latencies are spread evenly from ~2s down to ~0. That
// is 200 of 600 requests, so:
//   - p99 (the top 6 values) is ≈ 1.95s
//   - ≈ 100 requests (t_i ∈ [1.5s, 2.5s]) see ≥ 1s
const (
	coRate     = 100
	coDuration = 6 * time.Second
	coStallAt  = 1500 * time.Millisecond
	coStall    = 2 * time.Second
	coLatency  = time.Millisecond
)

func startStalledServer(t *testing.T, t0 time.Time) *httptest.Server {
	srv, _ := startStalledStub(t, t0)
	return srv
}

func startStalledStub(t *testing.T, t0 time.Time) (*httptest.Server, *stubserver.Server) {
	t.Helper()
	stub := stubserver.New(coLatency)
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	timer := time.AfterFunc(time.Until(t0.Add(coStallAt)), func() { stub.Stall(coStall) })
	t.Cleanup(func() { timer.Stop() })
	return srv, stub
}

func newClient(t *testing.T) *http.Client {
	tr := &http.Transport{MaxIdleConns: 1000, MaxIdleConnsPerHost: 1000}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func countAtLeast(h *hdrhistogram.Histogram, d time.Duration) int64 {
	var n int64
	for _, b := range h.Distribution() {
		if b.From >= d.Microseconds() {
			n += b.Count
		}
	}
	return n
}

func TestOpenLoop_TwoSecondStallAppearsInTail(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~12s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag: never alongside another such test
	for _, c := range []struct {
		name                    string
		maxInFlight, queueDepth int
	}{
		// Every request is sent on time and held open by the server.
		{"ample capacity", 1000, 0},
		// 50 requests block in flight; the other ~150 wait in the local
		// queue and are sent only after the stall. Their latency is only
		// correct if it is measured from t_i, not from the actual send.
		{"in-flight cap reached", 50, 1000},
	} {
		t.Run(c.name, func(t *testing.T) {
			testStallAppearsInTail(t, c.maxInFlight, c.queueDepth, false)
		})
	}
}

// TestOpenLoop_TwoSecondStallAppearsInTail_POSTBody is the standard stall
// with a JSON body and headers on every request, under the in-flight cap:
// ~150 requests wait in the local queue during the stall, each holding its
// own reader over the shared body. The stall must show in the tail exactly
// as for a GET, and every request must reach the server intact.
func TestOpenLoop_TwoSecondStallAppearsInTail_POSTBody(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~6s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag: never alongside another such test
	testStallAppearsInTail(t, 50, 1000, true)
}

func testStallAppearsInTail(t *testing.T, maxInFlight, queueDepth int, post bool) {
	t0 := time.Now().Add(100 * time.Millisecond)
	srv, stub := startStalledStub(t, t0)

	var doer Doer = newGetDoer(t, srv.URL)
	if post {
		body := []byte(`{"query":"` + strings.Repeat("x", 4<<10) + `"}`)
		stub.Expect(stubserver.Expectation{
			Method: http.MethodPost, Host: "api.example.test", Body: body,
			Header: map[string]string{"Authorization": "Bearer t0k3n", "Content-Type": "application/json", "X-Request-Tag": "loadforge"},
		})
		d, err := NewHTTPDoer(newClient(t), postRequest(srv.URL, body))
		if err != nil {
			t.Fatal(err)
		}
		doer = d
	}

	e, err := New(Config{
		Rate: coRate, Duration: coDuration,
		MaxInFlight: maxInFlight, QueueDepth: queueDepth,
		RequestTimeout: 10 * time.Second, DrainTimeout: 10 * time.Second,
	}, doer)
	if err != nil {
		t.Fatal(err)
	}
	out, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	res := out.Total
	checkAccounting(t, res)

	want := int64(coRate * coDuration / time.Second)
	if res.Intended != want || res.OK != want {
		t.Errorf("intended=%d ok=%d, want %d each: requests were skipped or failed", res.Intended, res.OK, want)
	}
	if post {
		if m, mm := stub.Counts(); m != want || mm != 0 {
			t.Errorf("server saw %d intact requests and %d altered, want %d and 0", m, mm, want)
		}
	}
	if p99 := p(res.Latency, 99); p99 < 1800*time.Millisecond {
		t.Errorf("latency p99 = %v, want ≥ 1.8s: the 2s stall is hidden", p99)
	}
	if max := dur(res.Latency.Max()); max < 1950*time.Millisecond || max > 2200*time.Millisecond {
		t.Errorf("latency max = %v, want ≈ 2s (1.95s–2.2s)", max)
	}
	if n := countAtLeast(res.Latency, time.Second); n < 90 || n > 115 {
		t.Errorf("%d requests ≥ 1s, want ≈ 100 (90–115): the stall's shape is wrong", n)
	}
	if p50 := p(res.Latency, 50); p50 > 100*time.Millisecond {
		t.Errorf("latency p50 = %v, want < 100ms: requests outside the stall should be fast", p50)
	}
	// The server stalled, not the generator: lag must stay healthy.
	if lag := p(res.DispatchLag, 99); lag > healthyLagP99 {
		t.Errorf("dispatch lag p99 = %v, want ≤ %v: the server stall leaked into the dispatcher", lag, healthyLagP99)
	}
	// Nor into the achieved rate: the dispatch window is the 6s schedule,
	// cut short only if the last request completed before the schedule's end.
	if w := res.DispatchWindow; w < coDuration-time.Second/coRate || w > coDuration+healthyLagP99 {
		t.Errorf("dispatch window = %v, want the scheduled %v", w, coDuration)
	}
	if r := achieved(res, coRate); r < 0.99 {
		t.Errorf("achieved ÷ target = %.4f, want ≥ 0.99: a server stall was charged to the generator", r)
	}
	t.Logf("open loop: p50=%v p99=%v max=%v ≥1s=%d lag p99=%v send-delay max=%v",
		p(res.Latency, 50), p(res.Latency, 99), dur(res.Latency.Max()), countAtLeast(res.Latency, time.Second),
		p(res.DispatchLag, 99), dur(res.SendDelay.Max()))
}

// TestClosedLoop_HidesStall_Contrast runs the same scenario through a naive
// closed-loop generator that measures from the actual send time. It shows
// that the open-loop assertions above catch coordinated omission: here the
// stall is a single slow sample and p99 looks healthy.
func TestClosedLoop_HidesStall_Contrast(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~6s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag: never alongside another such test
	t0 := time.Now().Add(100 * time.Millisecond)
	srv := startStalledServer(t, t0)
	doer := newGetDoer(t, srv.URL)
	h := NewHistogram()

	time.Sleep(time.Until(t0))
	ticker := time.NewTicker(time.Second / coRate) // drops ticks while blocked
	defer ticker.Stop()
	for time.Since(t0) < coDuration {
		<-ticker.C
		sent := time.Now()
		if err := doer.Do(context.Background()); err != nil {
			t.Fatal(err)
		}
		record(h, time.Since(sent)) // the bug: measured from the actual send
	}

	if h.TotalCount() >= coRate*int64(coDuration/time.Second)-100 {
		t.Errorf("closed loop sent %d requests; expected it to fall ~200 short during the stall", h.TotalCount())
	}
	if p99 := p(h, 99); p99 > 100*time.Millisecond {
		t.Errorf("closed-loop p99 = %v; expected it to hide the stall (< 100ms)", p99)
	}
	t.Logf("closed loop: sent=%d p99=%v max=%v", h.TotalCount(), p(h, 99), dur(h.Max()))
}

// TestGracefulStopDuringStall_RecordsStall stops the run in the middle of the
// standard stall, as STOP or the dead-man's switch does. The requests held by
// the frozen server must drain and record their full latency rather than be
// cut off, and the stall must be visible in the per-interval histograms the
// worker publishes, not only in the run totals.
//
// Stop at 2.5s: requests intended in [0, 2.5s) are released, ≈ 250. The 100
// intended during the stall, t_i ∈ [1.5s, 2.5s), complete at ~3.5s with
// latencies from ~2s down to ~1s, so p99 (the top 2–3 values) is ≈ 1.98s.
func TestGracefulStopDuringStall_RecordsStall(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~8s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag: never alongside another such test
	for _, c := range []struct {
		name                    string
		maxInFlight, queueDepth int
	}{
		{"ample capacity", 1000, 0},
		// At the stop, 50 requests are blocked in flight and ~50 wait in
		// the queue. Draining must still execute the queued ones.
		{"in-flight cap reached", 50, 1000},
	} {
		t.Run(c.name, func(t *testing.T) {
			testGracefulStopDuringStall(t, c.maxInFlight, c.queueDepth)
		})
	}
}

func testGracefulStopDuringStall(t *testing.T, maxInFlight, queueDepth int) {
	const stopAt = 2500 * time.Millisecond
	t0 := time.Now().Add(100 * time.Millisecond)
	srv := startStalledServer(t, t0)

	e, err := New(Config{
		Rate: coRate, Duration: time.Hour,
		MaxInFlight: maxInFlight, QueueDepth: queueDepth,
		RequestTimeout: 10 * time.Second, DrainTimeout: 10 * time.Second,
	}, newGetDoer(t, srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	stop := time.AfterFunc(time.Until(t0.Add(stopAt)), e.Stop)
	t.Cleanup(func() { stop.Stop() })
	rotated := rotateOnGrid(e, t0, time.Second)

	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatalf("Run after Stop: %v, want nil", err)
	}
	checkAccounting(t, res.Total)
	merged := checkIntervalsCoverRun(t, t0, <-rotated, res)

	if merged.Intended < 248 || merged.Intended > 252 {
		t.Errorf("intended = %d, want ≈ 250 (released before the stop at %v)", merged.Intended, stopAt)
	}
	if merged.OK != merged.Intended || merged.Unfinished != 0 || merged.Dropped != 0 {
		t.Errorf("ok=%d unfinished=%d dropped=%d of %d: Stop cut off requests held by the stall",
			merged.OK, merged.Unfinished, merged.Dropped, merged.Intended)
	}
	if p99 := p(merged.Latency, 99); p99 < 1800*time.Millisecond {
		t.Errorf("latency p99 = %v, want ≥ 1.8s: the 2s stall is hidden", p99)
	}
	if max := dur(merged.Latency.Max()); max < 1950*time.Millisecond || max > 2200*time.Millisecond {
		t.Errorf("latency max = %v, want ≈ 2s (1.95s–2.2s)", max)
	}
	if n := countAtLeast(merged.Latency, time.Second); n < 90 || n > 110 {
		t.Errorf("%d requests ≥ 1s, want ≈ 100 (90–110): the stall's shape is wrong", n)
	}
	if end := res.Final.End.Sub(t0); end < coStallAt+coStall {
		t.Errorf("run ended at %v, before the stall cleared at %v: it did not drain", end, coStallAt+coStall)
	}
	if lag := p(merged.DispatchLag, 99); lag > healthyLagP99 {
		t.Errorf("dispatch lag p99 = %v, want ≤ %v", lag, healthyLagP99)
	}
	// The window ends at the stop, not when the drain of the stall ends.
	if w, want := merged.DispatchWindow, e.stopAt.Sub(t0); w < want || w > want+healthyLagP99 {
		t.Errorf("dispatch window = %v, want the %v up to the stop", w, want)
	}
	if r := achieved(merged, coRate); r < 0.99 {
		t.Errorf("achieved ÷ target = %.4f, want ≥ 0.99", r)
	}
	t.Logf("graceful stop: intended=%d p99=%v max=%v ≥1s=%d final=[%v, %v]",
		merged.Intended, p(merged.Latency, 99), dur(merged.Latency.Max()),
		countAtLeast(merged.Latency, time.Second), res.Final.Start.Sub(t0), res.Final.End.Sub(t0))
}

// TestStallAtEndOfRun_DrainDoesNotLowerAchievedRate is the coordinated-
// omission case for the dispatch window (design.md §4.3, §5): the server
// freezes for 2s starting 0.5s before the schedule ends, so the run drains
// for ~1.5s after its last release while the worker keeps rotating.
//
// 100 req/s for 3s, stall over [2.5s, 4.5s). The 50 requests intended in
// [2.5s, 3s) complete at ~4.5s with latencies from 2s down to 1.5s: they are
// the top 1.7%, so p99 ≥ 1.5s and the max is ≈ 2s. The generator kept to its
// schedule, so achieved ÷ target must stay ≈ 1: the drain-only intervals
// carry no dispatch window and nothing intended.
func TestStallAtEndOfRun_DrainDoesNotLowerAchievedRate(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for ~5s")
	}
	timingtest.Exclusive(t) // asserts on dispatch lag: never alongside another such test
	const (
		duration = 3 * time.Second
		stallAt  = 2500 * time.Millisecond
	)
	t0 := time.Now().Add(100 * time.Millisecond)
	stub := stubserver.New(coLatency)
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	timer := time.AfterFunc(time.Until(t0.Add(stallAt)), func() { stub.Stall(coStall) })
	t.Cleanup(func() { timer.Stop() })

	e, err := New(Config{
		Rate: coRate, Duration: duration,
		MaxInFlight: 1000, QueueDepth: 0,
		RequestTimeout: 10 * time.Second, DrainTimeout: 10 * time.Second,
	}, newGetDoer(t, srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	rotated := rotateOnGrid(e, t0, time.Second)
	res, err := e.Run(context.Background(), t0)
	if err != nil {
		t.Fatal(err)
	}
	checkAccounting(t, res.Total)
	rot := <-rotated
	merged := checkIntervalsCoverRun(t, t0, rot, res)
	ivs := append(rot, res.Final)
	checkWindows(t, ivs, res.Total)

	want := int64(coRate * duration / time.Second)
	if merged.Intended != want || merged.OK != want {
		t.Errorf("intended=%d ok=%d, want %d each", merged.Intended, merged.OK, want)
	}
	// The stall is recorded in full.
	if p99 := p(merged.Latency, 99); p99 < 1500*time.Millisecond {
		t.Errorf("latency p99 = %v, want ≥ 1.5s: the stall at the end of the run is hidden", p99)
	}
	if max := dur(merged.Latency.Max()); max < 1950*time.Millisecond || max > 2200*time.Millisecond {
		t.Errorf("latency max = %v, want ≈ 2s (1.95s–2.2s)", max)
	}
	if end := res.Final.End.Sub(t0); end < stallAt+coStall {
		t.Errorf("run ended at %v, before the stall cleared at %v: it did not drain", end, stallAt+coStall)
	}
	// The drain is not charged to the generator.
	drainOnly := 0
	for k, iv := range ivs {
		if !iv.Start.Before(e.rec.dispatchEnd) {
			drainOnly++
			if iv.DispatchWindow != 0 || iv.Intended != 0 {
				t.Errorf("drain interval %d [%v, %v]: window %v, intended %d, want 0 and 0",
					k, iv.Start.Sub(t0), iv.End.Sub(t0), iv.DispatchWindow, iv.Intended)
			}
		}
	}
	if drainOnly < 2 {
		t.Errorf("%d drain-only intervals, want ≥ 2 (the rotation at 4s and the final one)", drainOnly)
	}
	if w := merged.DispatchWindow; w != e.rec.dispatchEnd.Sub(t0) || w < duration || w > duration+healthyLagP99 {
		t.Errorf("dispatch window = %v, want the scheduled %v, not the %v the run lasted", w, duration, res.Final.End.Sub(t0))
	}
	if r := achieved(merged, coRate); r < 0.99 {
		t.Errorf("achieved ÷ target = %.4f, want ≥ 0.99: the drain after a stall lowered the rate", r)
	}
	if lag := p(merged.DispatchLag, 99); lag > healthyLagP99 {
		t.Errorf("dispatch lag p99 = %v, want ≤ %v", lag, healthyLagP99)
	}
	t.Logf("stall at end: p99=%v max=%v window=%v run=%v achieved=%.4f",
		p(merged.Latency, 99), dur(merged.Latency.Max()), merged.DispatchWindow, res.Final.End.Sub(t0), achieved(merged, coRate))
}
