package transport

import (
	"strings"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/loadforge/loadforge/internal/engine"
)

func histOf(us ...int64) *hdrhistogram.Histogram {
	h := engine.NewHistogram()
	for _, v := range us {
		_ = h.RecordValue(v)
	}
	return h
}

// validSnapshot has 5 intended: 2 ok, 1 error, 1 timeout and 1 dropped.
func validSnapshot() *Snapshot {
	start := time.Date(2026, 11, 4, 12, 0, 0, 123456789, time.UTC)
	return &Snapshot{
		RunID: "run-1", WorkerID: "w_7", Seq: 42,
		IntervalStart: start, IntervalEnd: start.Add(time.Second),
		IntervalNS: int64(time.Second) + 417, // monotonic; need not match the labels
		DispatchNS: int64(time.Second) - 3_000,
		// 1s at 3/s then the rest at 7/s: what a RATE inside it gives.
		ExpectedMReq: 4_987, TargetMRate: 7_000,
		Latency:     histOf(900, 2_000_000, 1_500, 60_000_000),
		SendDelay:   histOf(10, 20, 30, 40),
		DispatchLag: histOf(1, 2, 3, 4, 5),
		Intended:    5, OK: 2, Errors: 1, Timeouts: 1, Dropped: 1, Clamped: 1,
		CPUNS: 1_250_000_000, CPUWindowNS: int64(time.Second) + 911, GOMAXPROCS: 4,
	}
}

func roundTrip(t *testing.T, s *Snapshot) *Snapshot {
	t.Helper()
	b, err := EncodeSnapshot(s)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeSnapshot(b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return got
}

func TestSnapshotRoundTripKeepsEveryField(t *testing.T) {
	for _, c := range []struct {
		name string
		mut  func(*Snapshot)
	}{
		{"interval", func(*Snapshot) {}},
		{"final", func(s *Snapshot) { s.Final, s.Reason = true, ReasonDeadman }},
		{"empty", func(s *Snapshot) {
			s.Latency, s.SendDelay, s.DispatchLag = histOf(), histOf(), histOf()
			s.Intended, s.OK, s.Errors, s.Timeouts, s.Dropped, s.Clamped = 0, 0, 0, 0, 0, 0
			s.Unfinished = 3 // cut off while queued: counted, no latency
		}},
		{"no cpu reading", func(s *Snapshot) { s.CPUNS, s.CPUWindowNS = 0, 0 }},
		{"drain only", func(s *Snapshot) { s.DispatchNS, s.ExpectedMReq = 0, 0 }},
		{"huge rate", func(s *Snapshot) { s.ExpectedMReq, s.TargetMRate = 1<<50, 1<<52 }},
		{"whole interval dispatching", func(s *Snapshot) { s.DispatchNS = s.IntervalNS }},
	} {
		t.Run(c.name, func(t *testing.T) {
			want := validSnapshot()
			c.mut(want)
			got := roundTrip(t, want)

			for name, h := range map[string][2]*hdrhistogram.Histogram{
				"latency": {got.Latency, want.Latency}, "send_delay": {got.SendDelay, want.SendDelay},
				"dispatch_lag": {got.DispatchLag, want.DispatchLag},
			} {
				if !h[0].Equals(h[1]) {
					t.Errorf("%s histogram changed in transit", name)
				}
			}
			got.Latency, got.SendDelay, got.DispatchLag = nil, nil, nil
			want.Latency, want.SendDelay, want.DispatchLag = nil, nil, nil
			if !got.IntervalStart.Equal(want.IntervalStart) || !got.IntervalEnd.Equal(want.IntervalEnd) {
				t.Errorf("interval = [%v, %v], want [%v, %v]", got.IntervalStart, got.IntervalEnd, want.IntervalStart, want.IntervalEnd)
			}
			got.IntervalStart, got.IntervalEnd = want.IntervalStart, want.IntervalEnd
			if *got != *want {
				t.Errorf("decoded %+v\nwant    %+v", *got, *want)
			}
		})
	}
}

func TestSnapshotDecodeSkipsUnknownFields(t *testing.T) {
	b, err := EncodeSnapshot(validSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // repeated unknown fields are allowed too
		b = protowire.AppendTag(b, 99, protowire.BytesType)
		b = protowire.AppendBytes(b, []byte("from the future"))
	}
	if _, err := DecodeSnapshot(b); err != nil {
		t.Errorf("unknown field rejected: %v", err)
	}
}

func TestSnapshotDecodeRejectsBadInput(t *testing.T) {
	good, err := EncodeSnapshot(validSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	withField := func(n protowire.Number, v []byte) []byte {
		b := append([]byte(nil), good...)
		b = protowire.AppendTag(b, n, protowire.BytesType)
		return protowire.AppendBytes(b, v)
	}
	// replaceField swaps the value of a bytes field in place, so decoding
	// reaches the value rather than failing on a repeated field.
	replaceField := func(n protowire.Number, v []byte) []byte {
		var out []byte
		for b := good; len(b) > 0; {
			num, typ, tn := protowire.ConsumeTag(b)
			fn := protowire.ConsumeFieldValue(num, typ, b[tn:])
			if num == n {
				out = protowire.AppendTag(out, n, protowire.BytesType)
				out = protowire.AppendBytes(out, v)
			} else {
				out = append(out, b[:tn+fn]...)
			}
			b = b[tn+fn:]
		}
		return out
	}
	withVersion := func(v uint64) []byte { return setVersion(good, v) }
	// dropField removes a field, as a version 1 worker would have sent it.
	dropField := func(n protowire.Number) []byte {
		var out []byte
		for b := good; len(b) > 0; {
			num, typ, tn := protowire.ConsumeTag(b)
			fn := protowire.ConsumeFieldValue(num, typ, b[tn:])
			if num != n {
				out = append(out, b[:tn+fn]...)
			}
			b = b[tn+fn:]
		}
		return out
	}
	// A version 1 payload: version 1 and no interval_ns.
	v1 := setVersion(dropField(fIntervalNS), 1)
	// A version 2 payload: version 2 and no CPU fields.
	v2 := setVersion(dropField(fCPUNS), 2)
	v2 = dropFieldFrom(dropFieldFrom(v2, fCPUWindowNS), fGOMAXPROCS)
	// A version 3 payload: version 3 and no dispatch_ns.
	v3 := setVersion(dropFieldFrom(dropFieldFrom(dropField(fDispatchNS), fExpectedMReq), fTargetMRate), 3)
	// A version 4 payload: version 4 and no expected_mreq or target_mrate.
	v4 := setVersion(dropFieldFrom(dropField(fExpectedMReq), fTargetMRate), 4)
	wideHist, _ := hdrhistogram.New(1, 3_600_000_000, 3).Encode(hdrhistogram.V2CompressedEncodingCookieBase)

	for name, b := range map[string][]byte{
		"empty":                    nil,
		"truncated":                good[:len(good)/2],
		"version 1":                v1,
		"version 2":                v2,
		"version 2 tag on v3 body": withVersion(2),
		"version 3":                v3,
		"version 3 tag on v5 body": withVersion(3),
		"version 4":                v4,
		"version 4 tag on v5 body": withVersion(4),
		"unknown version":          withVersion(6),
		"no expected_mreq":         dropField(fExpectedMReq),
		"no target_mrate":          dropField(fTargetMRate),
		"repeated expected_mreq":   withVarint(good, fExpectedMReq, protowire.EncodeZigZag(1)),
		"repeated target_mrate":    withVarint(good, fTargetMRate, protowire.EncodeZigZag(7_000)),
		"no dispatch_ns":           dropField(fDispatchNS),
		"repeated dispatch_ns":     withVarint(good, fDispatchNS, protowire.EncodeZigZag(1)),
		"no cpu_ns":                dropField(fCPUNS),
		"no cpu_window_ns":         dropField(fCPUWindowNS),
		"no gomaxprocs":            dropField(fGOMAXPROCS),
		"repeated cpu field":       withVarint(good, fGOMAXPROCS, protowire.EncodeZigZag(8)),
		"no interval_ns":           dropField(fIntervalNS),
		"no version":               withVersion(0),
		"repeated known field":     withField(fRunID, []byte("run-2")),
		"short histogram":          replaceField(fLatencyHist, []byte("AAAAAAAA")), // panics in hdrhistogram.Decode
		"garbage histogram":        replaceField(fLatencyHist, []byte(strings.Repeat("QUJD", 20))),
		"histogram of wrong range": replaceField(fLatencyHist, wideHist),
	} {
		_, err := DecodeSnapshot(b)
		t.Logf("%s: %v", name, err)
		if err == nil {
			t.Errorf("%s: decoded without error", name)
		}
	}
}

// dropFieldFrom removes every occurrence of field n from b.
func dropFieldFrom(b []byte, n protowire.Number) []byte {
	var out []byte
	for len(b) > 0 {
		num, typ, tn := protowire.ConsumeTag(b)
		fn := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if num != n {
			out = append(out, b[:tn+fn]...)
		}
		b = b[tn+fn:]
	}
	return out
}

func withVarint(b []byte, n protowire.Number, v uint64) []byte {
	out := append([]byte(nil), b...)
	out = protowire.AppendTag(out, n, protowire.VarintType)
	return protowire.AppendVarint(out, v)
}

// setVersion rewrites the version, which Encode always writes first.
func setVersion(b []byte, v uint64) []byte {
	_, _, n := protowire.ConsumeTag(b)
	_, m := protowire.ConsumeVarint(b[n:])
	out := protowire.AppendTag(nil, fVersion, protowire.VarintType)
	out = protowire.AppendVarint(out, v)
	return append(out, b[n+m:]...)
}

func TestSnapshotValidateRejectsInconsistentData(t *testing.T) {
	for name, mut := range map[string]func(*Snapshot){
		"bad run id":           func(s *Snapshot) { s.RunID = "run.1" },
		"colon in worker id":   func(s *Snapshot) { s.WorkerID = "a:b" },
		"end before start":     func(s *Snapshot) { s.IntervalEnd = s.IntervalStart.Add(-time.Nanosecond) },
		"latency count":        func(s *Snapshot) { s.OK++ },
		"lag count":            func(s *Snapshot) { s.Intended++ },
		"send delay count":     func(s *Snapshot) { _ = s.SendDelay.RecordValue(5) },
		"negative count":       func(s *Snapshot) { s.Unfinished = -1 },
		"negative interval_ns": func(s *Snapshot) { s.IntervalNS = -1 },
		"negative dispatch_ns": func(s *Snapshot) { s.DispatchNS = -1 },
		"dispatch > interval":  func(s *Snapshot) { s.DispatchNS = s.IntervalNS + 1 },
		"negative expected":    func(s *Snapshot) { s.ExpectedMReq = -1 },
		"expected, no window":  func(s *Snapshot) { s.DispatchNS = 0 },
		"zero target rate":     func(s *Snapshot) { s.TargetMRate = 0 },
		"negative target rate": func(s *Snapshot) { s.TargetMRate = -7_000 },
		"missing histogram":    func(s *Snapshot) { s.SendDelay = nil },
		"wrong precision":      func(s *Snapshot) { s.DispatchLag = hdrhistogram.New(1, 60_000_000, 2) },
		"final without reason": func(s *Snapshot) { s.Final = true },
		"reason without final": func(s *Snapshot) { s.Reason = ReasonStop },
		"unknown reason":       func(s *Snapshot) { s.Final, s.Reason = true, "bored" },
		"negative cpu_ns":      func(s *Snapshot) { s.CPUNS = -1 },
		"negative cpu window":  func(s *Snapshot) { s.CPUWindowNS = -1 },
		"cpu without window":   func(s *Snapshot) { s.CPUWindowNS = 0 },
		"zero gomaxprocs":      func(s *Snapshot) { s.GOMAXPROCS = 0 },
	} {
		s := validSnapshot()
		mut(s)
		if _, err := EncodeSnapshot(s); err == nil {
			t.Errorf("%s: encoded without error", name)
		}
	}
}

func TestSnapshotKey(t *testing.T) {
	if got := string(SnapshotKey("run-1", "w_7")); got != "run-1:w_7" {
		t.Errorf("key = %q, want %q", got, "run-1:w_7")
	}
}
