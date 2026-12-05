package transport

import (
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/loadforge/loadforge/internal/engine"
)

// SnapshotTopic carries one snapshot per worker per second (design.md §4.3).
const SnapshotTopic = "loadforge.hdr.snapshots"

// SnapshotVersion is the payload version written by Encode. Decode rejects
// any other. Version 2 added the required interval_ns field; version 3 the
// required CPU fields cpu_ns, cpu_window_ns and gomaxprocs; version 4 the
// required dispatch_ns; version 5 the required expected_mreq and
// target_mrate.
const SnapshotVersion = 5

// StopReason says why a worker's stream ended. It is set only on the final
// snapshot.
type StopReason string

const (
	ReasonCompleted StopReason = "completed" // the run reached its duration
	ReasonStop      StopReason = "stop"      // STOP command
	ReasonDeadman   StopReason = "deadman"   // no controller heartbeat (§6.3)
	ReasonShutdown  StopReason = "shutdown"  // the worker process is exiting
)

func (r StopReason) valid() bool {
	switch r {
	case ReasonCompleted, ReasonStop, ReasonDeadman, ReasonShutdown:
		return true
	}
	return false
}

// Snapshot is one worker's recording interval. Histograms are in
// microseconds over the standard range (engine.NewHistogram).
//
// IntervalStart and IntervalEnd are wall-clock labels for display and
// alignment only; durations are never computed from them.
type Snapshot struct {
	RunID    string
	WorkerID string
	Seq      uint64 // contiguous from 0 for each (RunID, WorkerID)

	IntervalStart, IntervalEnd time.Time
	// IntervalNS is the interval's length on the worker's monotonic clock.
	// Rates are computed from it, never from the wall-clock labels.
	IntervalNS int64
	// DispatchNS is the part of IntervalNS during which the worker's
	// dispatcher was keeping to its schedule (engine.Interval.DispatchWindow):
	// 0 for an interval spent only draining or before t0. The achieved ÷
	// target rate signal is Σintended ÷ (ΣExpectedMReq / 1000) (design.md §5).
	DispatchNS int64
	// ExpectedMReq is the number of releases the worker's schedule called
	// for during DispatchNS, in thousandths of a request: the integral of
	// the schedule's rate over the dispatch window (engine.Interval
	// .ExpectedMReq). It is 0 whenever DispatchNS is. It stays correct when
	// the rate changes mid-run (RATE, design.md §4.2).
	ExpectedMReq int64
	// TargetMRate is the rate of the last segment the worker's schedule held
	// when the interval closed, in milli-requests per second: the most
	// recent rate the worker accepted, including one that takes effect
	// later. Always positive.
	TargetMRate int64

	Latency     *hdrhistogram.Histogram // completion − intended send time
	SendDelay   *hdrhistogram.Histogram // execution start − intended send time
	DispatchLag *hdrhistogram.Histogram // release − intended send time

	Intended   int64
	OK         int64
	Errors     int64
	Timeouts   int64
	Dropped    int64 // generator_dropped
	Unfinished int64
	Clamped    int64

	// CPU is the worker process's CPU use over this interval (design.md
	// §4.3, §5): CPUNS of user plus system time over CPUWindowNS on the
	// monotonic clock, with GOMAXPROCS processors. CPUWindowNS = 0 means no
	// reading (a run that never started, or a platform or call that could
	// not measure it); CPUNS is then 0 too.
	CPUNS       int64
	CPUWindowNS int64
	GOMAXPROCS  int64

	Final  bool
	Reason StopReason // set if and only if Final
}

// SnapshotKey is the Kafka message key, so that each worker's snapshots go
// to one partition in order.
func SnapshotKey(runID, workerID string) []byte {
	return []byte(runID + ":" + workerID)
}

// Validate checks the invariants every snapshot must satisfy.
func (s *Snapshot) Validate() error {
	if err := ValidateID("run_id", s.RunID); err != nil {
		return err
	}
	if err := ValidateID("worker_id", s.WorkerID); err != nil {
		return err
	}
	// Compare what goes on the wire, not monotonic readings, so that the
	// decoder accepts everything the encoder does.
	if s.IntervalStart.IsZero() || s.IntervalEnd.UnixNano() < s.IntervalStart.UnixNano() {
		return fmt.Errorf("transport: snapshot interval [%v, %v] is invalid", s.IntervalStart, s.IntervalEnd)
	}
	if s.IntervalNS < 0 {
		return fmt.Errorf("transport: snapshot interval_ns %d is negative", s.IntervalNS)
	}
	if s.DispatchNS < 0 || s.DispatchNS > s.IntervalNS {
		return fmt.Errorf("transport: snapshot dispatch_ns %d is outside [0, interval_ns %d]", s.DispatchNS, s.IntervalNS)
	}
	if s.ExpectedMReq < 0 {
		return fmt.Errorf("transport: snapshot expected_mreq %d is negative", s.ExpectedMReq)
	}
	if s.DispatchNS == 0 && s.ExpectedMReq != 0 {
		return fmt.Errorf("transport: snapshot expects %d mreq without a dispatch window", s.ExpectedMReq)
	}
	if s.TargetMRate < 1 {
		return fmt.Errorf("transport: snapshot target_mrate %d is not positive", s.TargetMRate)
	}
	if s.CPUNS < 0 || s.CPUWindowNS < 0 {
		return fmt.Errorf("transport: snapshot cpu_ns %d or cpu_window_ns %d is negative", s.CPUNS, s.CPUWindowNS)
	}
	if s.CPUWindowNS == 0 && s.CPUNS != 0 {
		return fmt.Errorf("transport: snapshot has cpu_ns %d without a cpu window", s.CPUNS)
	}
	if s.GOMAXPROCS < 1 {
		return fmt.Errorf("transport: snapshot gomaxprocs %d is below 1", s.GOMAXPROCS)
	}
	for _, h := range []struct {
		name string
		h    *hdrhistogram.Histogram
	}{{"latency", s.Latency}, {"send_delay", s.SendDelay}, {"dispatch_lag", s.DispatchLag}} {
		if err := checkRange(h.name, h.h); err != nil {
			return err
		}
	}
	for _, c := range []int64{s.Intended, s.OK, s.Errors, s.Timeouts, s.Dropped, s.Unfinished, s.Clamped} {
		if c < 0 {
			return errors.New("transport: snapshot has a negative count")
		}
	}
	// The engine records each value together with its counter, under one
	// lock, so these hold for every interval.
	if completed := s.OK + s.Errors + s.Timeouts; s.Latency.TotalCount() != completed {
		return fmt.Errorf("transport: latency histogram has %d values for %d completed requests", s.Latency.TotalCount(), completed)
	}
	if s.SendDelay.TotalCount() != s.Latency.TotalCount() {
		return fmt.Errorf("transport: send-delay histogram has %d values, latency has %d", s.SendDelay.TotalCount(), s.Latency.TotalCount())
	}
	if s.DispatchLag.TotalCount() != s.Intended {
		return fmt.Errorf("transport: lag histogram has %d values for %d intended requests", s.DispatchLag.TotalCount(), s.Intended)
	}
	if s.Final != (s.Reason != "") {
		return errors.New("transport: a reason must be set on the final snapshot and only there")
	}
	if s.Final && !s.Reason.valid() {
		return fmt.Errorf("transport: unknown stop reason %q", s.Reason)
	}
	return nil
}

var stdHist = engine.NewHistogram()

func checkRange(name string, h *hdrhistogram.Histogram) error {
	if h == nil {
		return fmt.Errorf("transport: %s histogram is missing", name)
	}
	if h.LowestTrackableValue() != stdHist.LowestTrackableValue() ||
		h.HighestTrackableValue() != stdHist.HighestTrackableValue() ||
		h.SignificantFigures() != stdHist.SignificantFigures() {
		return fmt.Errorf("transport: %s histogram covers [%d, %d] at %d digits, want [%d, %d] at %d",
			name, h.LowestTrackableValue(), h.HighestTrackableValue(), h.SignificantFigures(),
			stdHist.LowestTrackableValue(), stdHist.HighestTrackableValue(), stdHist.SignificantFigures())
	}
	return nil
}

// Protobuf field numbers. The payload is hand-encoded with protowire, so
// this list is the schema; numbers are never reused. Timestamps and counts
// are sint64 (zigzag); version, seq and final are uint64.
const (
	fVersion       protowire.Number = 1
	fRunID         protowire.Number = 2
	fWorkerID      protowire.Number = 3
	fSeq           protowire.Number = 4
	fIntervalStart protowire.Number = 5 // unix nanoseconds
	fIntervalEnd   protowire.Number = 6
	fLatencyHist   protowire.Number = 7 // HDR V2 compressed, base64
	fLagHist       protowire.Number = 8
	fSendDelayHist protowire.Number = 9
	fOK            protowire.Number = 10
	fErr           protowire.Number = 11
	fTimeout       protowire.Number = 12
	fDropped       protowire.Number = 13
	fIntended      protowire.Number = 14
	fUnfinished    protowire.Number = 15
	fClamped       protowire.Number = 16
	fFinal         protowire.Number = 17
	fReason        protowire.Number = 18
	fIntervalNS    protowire.Number = 19 // monotonic length, required since version 2
	fCPUNS         protowire.Number = 20 // process CPU time in the interval, required since version 3
	fCPUWindowNS   protowire.Number = 21 // monotonic time the CPU reading covers; 0 = no reading
	fGOMAXPROCS    protowire.Number = 22 // the worker's GOMAXPROCS, ≥ 1
	fDispatchNS    protowire.Number = 23 // monotonic dispatch window within the interval, required since version 4
	fExpectedMReq  protowire.Number = 24 // expected releases × 1000 over the dispatch window, required since version 5
	fTargetMRate   protowire.Number = 25 // the schedule's latest rate × 1000, required since version 5
)

// lastKnownField is the highest field number this version defines.
const lastKnownField = fTargetMRate

// EncodeSnapshot validates s and serialises it.
func EncodeSnapshot(s *Snapshot) ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	var b []byte
	varint := func(n protowire.Number, v uint64) {
		b = protowire.AppendTag(b, n, protowire.VarintType)
		b = protowire.AppendVarint(b, v)
	}
	sint := func(n protowire.Number, v int64) { varint(n, protowire.EncodeZigZag(v)) }
	bytes := func(n protowire.Number, v []byte) {
		b = protowire.AppendTag(b, n, protowire.BytesType)
		b = protowire.AppendBytes(b, v)
	}
	varint(fVersion, SnapshotVersion)
	bytes(fRunID, []byte(s.RunID))
	bytes(fWorkerID, []byte(s.WorkerID))
	varint(fSeq, s.Seq)
	sint(fIntervalStart, s.IntervalStart.UnixNano())
	sint(fIntervalEnd, s.IntervalEnd.UnixNano())
	sint(fIntervalNS, s.IntervalNS)
	sint(fCPUNS, s.CPUNS)
	sint(fCPUWindowNS, s.CPUWindowNS)
	sint(fGOMAXPROCS, s.GOMAXPROCS)
	sint(fDispatchNS, s.DispatchNS)
	sint(fExpectedMReq, s.ExpectedMReq)
	sint(fTargetMRate, s.TargetMRate)
	for _, h := range []struct {
		n protowire.Number
		h *hdrhistogram.Histogram
	}{{fLatencyHist, s.Latency}, {fLagHist, s.DispatchLag}, {fSendDelayHist, s.SendDelay}} {
		enc, err := h.h.Encode(hdrhistogram.V2CompressedEncodingCookieBase)
		if err != nil {
			return nil, fmt.Errorf("transport: encode histogram: %w", err)
		}
		bytes(h.n, enc)
	}
	sint(fOK, s.OK)
	sint(fErr, s.Errors)
	sint(fTimeout, s.Timeouts)
	sint(fDropped, s.Dropped)
	sint(fIntended, s.Intended)
	sint(fUnfinished, s.Unfinished)
	sint(fClamped, s.Clamped)
	if s.Final {
		varint(fFinal, 1)
		bytes(fReason, []byte(s.Reason))
	}
	return b, nil
}

// DecodeSnapshot parses and validates a payload written by EncodeSnapshot.
// Unknown fields are skipped, so fields can be added without a version bump.
func DecodeSnapshot(b []byte) (*Snapshot, error) {
	var (
		s       Snapshot
		version uint64
		start   int64
		end     int64
		seen    = map[protowire.Number]bool{}
	)
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, fmt.Errorf("transport: snapshot: %w", protowire.ParseError(n))
		}
		b = b[n:]
		// Known fields are singular. Unknown ones may be repeated in a
		// later version.
		if seen[num] && num >= fVersion && num <= lastKnownField {
			return nil, fmt.Errorf("transport: snapshot: field %d repeated", num)
		}
		seen[num] = true

		var (
			v   uint64
			raw []byte
		)
		switch typ {
		case protowire.VarintType:
			v, n = protowire.ConsumeVarint(b)
		case protowire.BytesType:
			raw, n = protowire.ConsumeBytes(b)
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if n < 0 {
			return nil, fmt.Errorf("transport: snapshot field %d: %w", num, protowire.ParseError(n))
		}
		b = b[n:]

		var err error
		switch num {
		case fVersion:
			version, err = v, wantType(num, typ, protowire.VarintType)
		case fRunID:
			s.RunID, err = string(raw), wantType(num, typ, protowire.BytesType)
		case fWorkerID:
			s.WorkerID, err = string(raw), wantType(num, typ, protowire.BytesType)
		case fSeq:
			s.Seq, err = v, wantType(num, typ, protowire.VarintType)
		case fIntervalStart:
			start, err = sint64(num, typ, v)
		case fIntervalEnd:
			end, err = sint64(num, typ, v)
		case fLatencyHist:
			s.Latency, err = decodeHist(num, typ, raw)
		case fLagHist:
			s.DispatchLag, err = decodeHist(num, typ, raw)
		case fSendDelayHist:
			s.SendDelay, err = decodeHist(num, typ, raw)
		case fOK:
			s.OK, err = sint64(num, typ, v)
		case fErr:
			s.Errors, err = sint64(num, typ, v)
		case fTimeout:
			s.Timeouts, err = sint64(num, typ, v)
		case fDropped:
			s.Dropped, err = sint64(num, typ, v)
		case fIntended:
			s.Intended, err = sint64(num, typ, v)
		case fUnfinished:
			s.Unfinished, err = sint64(num, typ, v)
		case fClamped:
			s.Clamped, err = sint64(num, typ, v)
		case fFinal:
			s.Final, err = v == 1, wantType(num, typ, protowire.VarintType)
		case fReason:
			s.Reason, err = StopReason(raw), wantType(num, typ, protowire.BytesType)
		case fIntervalNS:
			s.IntervalNS, err = sint64(num, typ, v)
		case fCPUNS:
			s.CPUNS, err = sint64(num, typ, v)
		case fCPUWindowNS:
			s.CPUWindowNS, err = sint64(num, typ, v)
		case fGOMAXPROCS:
			s.GOMAXPROCS, err = sint64(num, typ, v)
		case fDispatchNS:
			s.DispatchNS, err = sint64(num, typ, v)
		case fExpectedMReq:
			s.ExpectedMReq, err = sint64(num, typ, v)
		case fTargetMRate:
			s.TargetMRate, err = sint64(num, typ, v)
		}
		if err != nil {
			return nil, err
		}
	}
	if version != SnapshotVersion {
		return nil, fmt.Errorf("transport: snapshot version %d, want %d", version, SnapshotVersion)
	}
	if !seen[fIntervalStart] || !seen[fIntervalEnd] {
		return nil, errors.New("transport: snapshot interval is missing")
	}
	if !seen[fIntervalNS] {
		return nil, errors.New("transport: snapshot interval_ns is missing")
	}
	if !seen[fCPUNS] || !seen[fCPUWindowNS] || !seen[fGOMAXPROCS] {
		return nil, errors.New("transport: snapshot cpu_ns, cpu_window_ns or gomaxprocs is missing")
	}
	if !seen[fDispatchNS] {
		return nil, errors.New("transport: snapshot dispatch_ns is missing")
	}
	if !seen[fExpectedMReq] || !seen[fTargetMRate] {
		return nil, errors.New("transport: snapshot expected_mreq or target_mrate is missing")
	}
	s.IntervalStart, s.IntervalEnd = time.Unix(0, start), time.Unix(0, end)
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

func wantType(num protowire.Number, got, want protowire.Type) error {
	if got != want {
		return fmt.Errorf("transport: snapshot field %d has wire type %d, want %d", num, got, want)
	}
	return nil
}

func sint64(num protowire.Number, typ protowire.Type, v uint64) (int64, error) {
	if err := wantType(num, typ, protowire.VarintType); err != nil {
		return 0, err
	}
	return protowire.DecodeZigZag(v), nil
}

// decodeHist decodes a histogram field. Its range is checked by Validate.
func decodeHist(num protowire.Number, typ protowire.Type, raw []byte) (*hdrhistogram.Histogram, error) {
	if err := wantType(num, typ, protowire.BytesType); err != nil {
		return nil, err
	}
	h, err := decodeHDR(raw)
	if err != nil {
		return nil, fmt.Errorf("transport: snapshot field %d: %w", num, err)
	}
	return h, nil
}

// DecodeHistogram decodes an HDR V2 compressed histogram (the encoding
// snapshots carry) and checks that it covers the standard range.
func DecodeHistogram(raw []byte) (*hdrhistogram.Histogram, error) {
	h, err := decodeHDR(raw)
	if err != nil {
		return nil, fmt.Errorf("transport: %w", err)
	}
	if err := checkRange("encoded", h); err != nil {
		return nil, err
	}
	return h, nil
}

// EncodeHistogram is the inverse of DecodeHistogram.
func EncodeHistogram(h *hdrhistogram.Histogram) ([]byte, error) {
	if err := checkRange("encoded", h); err != nil {
		return nil, err
	}
	b, err := h.Encode(hdrhistogram.V2CompressedEncodingCookieBase)
	if err != nil {
		return nil, fmt.Errorf("transport: encode histogram: %w", err)
	}
	return b, nil
}

// decodeHDR guards hdrhistogram.Decode, which panics on short input.
func decodeHDR(raw []byte) (h *hdrhistogram.Histogram, err error) {
	if base64.StdEncoding.DecodedLen(len(raw)) < 8 {
		return nil, errors.New("histogram too short")
	}
	defer func() {
		if r := recover(); r != nil {
			h, err = nil, fmt.Errorf("corrupt histogram: %v", r)
		}
	}()
	return hdrhistogram.Decode(raw)
}
