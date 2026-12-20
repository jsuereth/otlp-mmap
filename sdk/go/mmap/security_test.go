package mmap

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// G-01: Concurrent Write*, Flush, Dropped*, DrainAll*, Notify, Dictionary ops + Close() under -race.
func TestSecurityG01ConcurrentWriteDictAndCloseStress(t *testing.T) {
	for round := 0; round < 5; round++ {
		dir := t.TempDir()
		path := filepath.Join(dir, fmt.Sprintf("stress-%d.otlp", round))
		sockPath := path + ".sock"

		srvFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("socket: %v", err)
		}
		if err := unix.Bind(srvFD, &unix.SockaddrUnix{Name: sockPath}); err != nil {
			_ = unix.Close(srvFD)
			t.Fatalf("bind: %v", err)
		}

		cfg := DefaultConfig(PresetStandard8MiB)
		cfg.EnableUDSDoorbell = true
		cfg.EnableFutexWakeup = true
		cfg.EnableColumnarMetrics = true
		cfg.MetricFlushInterval = 1 * time.Millisecond
		cfg.HeartbeatInterval = 2 * time.Millisecond

		w, err := CreateWriter(path, cfg)
		if err != nil {
			_ = unix.Close(srvFD)
			t.Fatalf("CreateWriter: %v", err)
		}

		kRef, err := w.Dict().InternString("stress.key")
		if err != nil {
			_ = w.Close()
			_ = unix.Close(srvFD)
			t.Fatalf("InternString: %v", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup

		// Writers hammering all 3 lanes + splitting oversized UpdateAttributes.
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				var splitAttrs []Attr
				for i := 0; i < 64; i++ {
					splitAttrs = append(splitAttrs, Attr{KeyRef: uint64(kRef), Value: StringValue("0123456789ABCDEF0123456789ABCDEF")})
				}
				for i := 0; i < 200; i++ {
					m := Measurement{MetricRef: 288, TimeUnixNano: vecT1 + uint64(i), IntValue: int64(i)}
					_ = w.WriteMeasurement(m)
					_ = w.WriteMeasurementDirect(&m)
					ev := SpanEvent{
						EventKind:  SpanEventUpdateAttributes,
						ScopeRef:   256,
						TraceID:    vecTraceID,
						SpanID:     vecSpanID,
						Attributes: splitAttrs,
					}
					_ = w.WriteSpanEvent(&ev)
					le := LogEvent{
						ScopeRef:       256,
						TimeUnixNano:   vecT1 + uint64(i),
						SeverityNumber: 9,
						HasBody:        true,
						Body:           StringValue("stress-log"),
					}
					_ = w.WriteLogEvent(&le)
				}
			}(g)
		}

		// Concurrent Flush, Notify (including UDS doorbell Sendto), and Dropped* readers.
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < 200; i++ {
					w.closeMu.RLock()
					if !w.closed.Load() {
						w.hdrAtomics.waitState.Store(WaitStateSleeping)
					}
					w.closeMu.RUnlock()
					_ = w.Flush()
					_ = w.DroppedFrames()
					_ = w.DroppedBytes()
					_ = w.MetricsDroppedFrames()
					_ = w.TracesDroppedFrames()
					_ = w.LogsDroppedFrames()
				}
			}()
		}

		// Concurrent DrainAll* consumers.
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 100; i++ {
				_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
				_, _ = w.DrainAllTraces(func(Frame) error { return nil })
				_, _ = w.DrainAllLogs(func(Frame) error { return nil })
			}
		}()

		// Concurrent Dictionary readers and writers.
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				d := w.Dict()
				for i := 0; i < 200; i++ {
					ref, err := d.InternString(fmt.Sprintf("k-%d-%d", id, i%32))
					if err == nil && ref != 0 {
						_, _ = d.ReadEntry(ref)
					}
					_, _ = d.InternAttributeSet([]Attr{{KeyRef: uint64(kRef), Value: IntValue(int64(i % 16))}})
					_ = d.End()
					_ = d.NumEntries()
					_ = d.RawBytes()
				}
			}(g)
		}

		// Two concurrent Close() callers racing with all of the above.
		var closeWG sync.WaitGroup
		for c := 0; c < 2; c++ {
			closeWG.Add(1)
			go func() {
				defer closeWG.Done()
				<-start
				time.Sleep(time.Duration(1+round) * time.Millisecond)
				_ = w.Close()
			}()
		}

		close(start)
		wg.Wait()
		closeWG.Wait()
		_ = unix.Close(srvFD)

		// Post-Close calls MUST fail cleanly without panic or SIGSEGV.
		if err := w.WriteMeasurementDirect(&Measurement{MetricRef: 288}); err != ErrClosed {
			t.Fatalf("post-close WriteMeasurementDirect = %v, want ErrClosed", err)
		}
		if err := w.WriteMeasurement(Measurement{MetricRef: 288}); err != ErrClosed {
			t.Fatalf("post-close WriteMeasurement = %v, want ErrClosed", err)
		}
		if err := w.WriteSpanEvent(&SpanEvent{EventKind: SpanEventEnd}); err != ErrClosed {
			t.Fatalf("post-close WriteSpanEvent = %v, want ErrClosed", err)
		}
		if err := w.WriteLogEvent(&LogEvent{}); err != ErrClosed {
			t.Fatalf("post-close WriteLogEvent = %v, want ErrClosed", err)
		}
		if _, err := w.DrainAllMetrics(func(Frame) error { return nil }); err != ErrClosed {
			t.Fatalf("post-close DrainAllMetrics = %v, want ErrClosed", err)
		}
		if _, err := w.DrainAllTraces(func(Frame) error { return nil }); err != ErrClosed {
			t.Fatalf("post-close DrainAllTraces = %v, want ErrClosed", err)
		}
		if _, err := w.DrainAllLogs(func(Frame) error { return nil }); err != ErrClosed {
			t.Fatalf("post-close DrainAllLogs = %v, want ErrClosed", err)
		}
		if w.DroppedFrames() != 0 || w.DroppedBytes() != 0 ||
			w.MetricsDroppedFrames() != 0 || w.TracesDroppedFrames() != 0 || w.LogsDroppedFrames() != 0 {
			t.Fatalf("post-close Dropped* should return 0 safely")
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("post-close Flush = %v, want nil", err)
		}
	}
}

// G-02: Dictionary methods must never nil-deref or panic after Close().
func TestSecurityG02DictionaryPostCloseSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dict-closed.otlp")
	w, err := CreateWriter(path, DefaultConfig(PresetEdge2MiB))
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	d := w.Dict()
	ref, err := d.InternString("existing")
	if err != nil {
		t.Fatalf("InternString: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := d.InternString("existing"); err != ErrClosed {
		t.Fatalf("post-close InternString(hit) = %v, want ErrClosed", err)
	}
	if _, err := d.InternString("new"); err != ErrClosed {
		t.Fatalf("post-close InternString(miss) = %v, want ErrClosed", err)
	}
	if _, err := d.InternString(""); err != ErrClosed {
		t.Fatalf("post-close InternString(empty) = %v, want ErrClosed", err)
	}
	if _, err := d.InternAttributeSet([]Attr{{KeyRef: uint64(ref), Value: IntValue(1)}}); err != ErrClosed {
		t.Fatalf("post-close InternAttributeSet = %v, want ErrClosed", err)
	}
	if _, err := d.WriteResource(ResourceEntry{}); err != ErrClosed {
		t.Fatalf("post-close WriteResource = %v, want ErrClosed", err)
	}
	if _, err := d.WriteScope(ScopeEntry{}); err != ErrClosed {
		t.Fatalf("post-close WriteScope = %v, want ErrClosed", err)
	}
	if _, err := d.WriteMetricRef(MetricRefEntry{AggKind: AggKindGauge}); err != ErrClosed {
		t.Fatalf("post-close WriteMetricRef = %v, want ErrClosed", err)
	}
	if _, err := d.ReadEntry(ref); err != ErrClosed {
		t.Fatalf("post-close ReadEntry = %v, want ErrClosed", err)
	}
	if err := d.acquireWriteLock(); err != ErrClosed {
		t.Fatalf("post-close acquireWriteLock = %v, want ErrClosed", err)
	}
	if d.End() != 0 || d.NumEntries() != 0 || d.RawBytes() != nil {
		t.Fatalf("post-close End/NumEntries/RawBytes should return zero values")
	}
}

// G-03: Symlink overwrite prevention, atomic replace without O_TRUNC, 0o660/0o750 perms, and O_CLOEXEC.
func TestSecurityG03AtomicCreateNoSymlinkPermsAndCLOEXEC(t *testing.T) {
	dir := t.TempDir()

	// 1. Symlink attack: target file MUST NOT be overwritten or truncated.
	victim := filepath.Join(dir, "victim.txt")
	const sentinel = "DO NOT OVERWRITE"
	if err := os.WriteFile(victim, []byte(sentinel), 0o600); err != nil {
		t.Fatalf("WriteFile victim: %v", err)
	}
	symPath := filepath.Join(dir, "symlink.otlp")
	if err := os.Symlink(victim, symPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if w, err := CreateWriter(symPath, DefaultConfig(PresetEdge2MiB)); err == nil {
		_ = w.Close()
		t.Fatalf("CreateWriter should reject symlink path")
	}
	gotVictim, err := os.ReadFile(victim)
	if err != nil || string(gotVictim) != sentinel {
		t.Fatalf("victim file was modified: got %q err=%v", string(gotVictim), err)
	}

	// 2. Permissions (no world bits) & FD_CLOEXEC on file and UDS socket.
	subDir := filepath.Join(dir, "nested")
	otlpPath := filepath.Join(subDir, "secure.otlp")
	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.EnableUDSDoorbell = true
	w1, err := CreateWriter(otlpPath, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w1.Close() }()

	dirInfo, err := os.Stat(subDir)
	if err != nil {
		t.Fatalf("Stat subdir: %v", err)
	}
	if dirInfo.Mode().Perm()&0o007 != 0 {
		t.Fatalf("subdir mode %o has world permissions (want 0o750 & ~umask)", dirInfo.Mode().Perm())
	}
	fileInfo, err := os.Stat(otlpPath)
	if err != nil {
		t.Fatalf("Stat otlp file: %v", err)
	}
	if fileInfo.Mode().Perm()&0o007 != 0 {
		t.Fatalf("otlp file mode %o has world permissions (want 0o660 & ~umask)", fileInfo.Mode().Perm())
	}

	fdFlags, err := unix.FcntlInt(w1.file.Fd(), unix.F_GETFD, 0)
	if err != nil || fdFlags&unix.FD_CLOEXEC == 0 {
		t.Fatalf("mmap file FD missing FD_CLOEXEC: flags=0x%x err=%v", fdFlags, err)
	}
	if w1.notify.udsFD >= 0 {
		udsFlags, err := unix.FcntlInt(uintptr(w1.notify.udsFD), unix.F_GETFD, 0)
		if err != nil || udsFlags&unix.FD_CLOEXEC == 0 {
			t.Fatalf("UDS socket FD missing FD_CLOEXEC: flags=0x%x err=%v", udsFlags, err)
		}
	}

	// 3. Atomic replace (os.Rename): recreating on the same path MUST create a new inode
	// and MUST NOT truncate the existing open inode (avoiding collector SIGBUS).
	var st1 unix.Stat_t
	if err := unix.Fstat(int(w1.file.Fd()), &st1); err != nil {
		t.Fatalf("Fstat w1: %v", err)
	}
	w2, err := CreateWriter(otlpPath, DefaultConfig(PresetEdge2MiB))
	if err != nil {
		t.Fatalf("CreateWriter replace: %v", err)
	}
	defer func() { _ = w2.Close() }()

	var st1After, st2 unix.Stat_t
	if err := unix.Fstat(int(w1.file.Fd()), &st1After); err != nil {
		t.Fatalf("Fstat w1 after replace: %v", err)
	}
	if err := unix.Fstat(int(w2.file.Fd()), &st2); err != nil {
		t.Fatalf("Fstat w2: %v", err)
	}
	if st1.Ino == st2.Ino {
		t.Fatalf("atomic replace reused same inode %d (would cause O_TRUNC SIGBUS)", st1.Ino)
	}
	if st1After.Size != st1.Size {
		t.Fatalf("old inode was truncated: before=%d after=%d", st1.Size, st1After.Size)
	}

	// 4. Verify no stray temp files were left behind.
	entries, err := os.ReadDir(subDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "secure.otlp" {
		t.Fatalf("unexpected files in %s: %v", subDir, entries)
	}
}

// G-04: Bounded in-process caches in Dictionary (strToRef, refToStr, attrSetRef).
func TestSecurityG04DictionaryBoundedCaches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bounded-dict.otlp")
	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.MaxStringCache = 16
	cfg.MaxAttrSetCache = 8
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	d := w.Dict()
	var firstKeyRef uint32
	for i := 0; i < 64; i++ {
		ref, err := d.InternString(fmt.Sprintf("key-%04d", i))
		if err != nil {
			t.Fatalf("InternString %d: %v", i, err)
		}
		if i == 0 {
			firstKeyRef = ref
		}
	}
	d.strMu.RLock()
	strLen := len(d.strToRef)
	revLen := len(d.refToStr)
	d.strMu.RUnlock()
	if strLen > 16 || revLen > 16 {
		t.Fatalf("string cache exceeded cap 16: strToRef=%d refToStr=%d", strLen, revLen)
	}

	var firstSetRef uint32
	for i := 0; i < 8; i++ {
		ref, err := d.InternAttributeSet([]Attr{{KeyRef: uint64(firstKeyRef), Value: IntValue(int64(i))}})
		if err != nil {
			t.Fatalf("InternAttributeSet %d: %v", i, err)
		}
		if i == 0 {
			firstSetRef = ref
		}
	}
	// Existing cached set must still hit.
	if got, err := d.InternAttributeSet([]Attr{{KeyRef: uint64(firstKeyRef), Value: IntValue(0)}}); err != nil || got != firstSetRef {
		t.Fatalf("cached attr set lookup = (%d, %v), want (%d, nil)", got, err, firstSetRef)
	}
	// 9th distinct set must return ErrDictFull instead of growing unboundedly.
	if _, err := d.InternAttributeSet([]Attr{{KeyRef: uint64(firstKeyRef), Value: IntValue(999)}}); err != ErrDictFull {
		t.Fatalf("InternAttributeSet past cap = %v, want ErrDictFull", err)
	}
	d.attrSetMu.RLock()
	asLen := len(d.attrSetRef)
	d.attrSetMu.RUnlock()
	if asLen > 8 {
		t.Fatalf("attrSetRef exceeded cap 8: got %d", asLen)
	}
}

// G-05: Integer overflows, uint32(minCap/8) truncation, growLocked overflow, and stale write_lock timeout.
func TestSecurityG05OverflowsTruncationAndStaleWriteLock(t *testing.T) {
	// 1. minCap >= 32 GiB must not truncate uint32(minCap / 8) to 0.
	desc := LaneDescriptor{
		SignalKind:    uint32(SignalMetrics),
		NumSPSCShards: 0,
		MPSCOffset:    FirstLaneOffset,
		MPSCCapacity:  uint64(1) << 35, // 32 GiB -> minCap/8 == 4 GiB == 1<<32
		MaxFrameSize:  4096,
		DefaultCodec:  uint32(CodecCompactBinary),
	}
	if err := desc.Validate(uint32(SignalMetrics)); err != nil {
		t.Fatalf("Validate with 32 GiB MPSCCapacity failed (truncation bug): %v", err)
	}

	// 2. CreateWriter layout overflow checks.
	dir := t.TempDir()
	cfgOverflow1 := DefaultConfig(PresetEdge2MiB)
	cfgOverflow1.InitialDictCapacity = math.MaxUint64 - 8
	if w, err := CreateWriter(filepath.Join(dir, "ov1.otlp"), cfgOverflow1); err == nil {
		_ = w.Close()
		t.Fatalf("expected error on overflowing InitialDictCapacity")
	}

	cfgOverflow2 := DefaultConfig(PresetEdge2MiB)
	cfgOverflow2.Metrics.NumSPSCShards = MaxSPSCShards
	cfgOverflow2.Metrics.SPSCShardCapacity = uint64(1) << 60
	if w, err := CreateWriter(filepath.Join(dir, "ov2.otlp"), cfgOverflow2); err == nil {
		_ = w.Close()
		t.Fatalf("expected error on overflowing SPSC lane size")
	}

	// 3. Dictionary.growLocked overflow safety (must not infinite-loop on newCap *= 2).
	path := filepath.Join(dir, "grow-lock.otlp")
	w, err := CreateWriter(path, DefaultConfig(PresetEdge2MiB))
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	d := w.Dict()
	d.mu.Lock()
	origMax := d.maxDictBytes
	origCap := d.capacity
	d.maxDictBytes = math.MaxUint64
	d.capacity = uint64(1) << 63
	growErr := d.growLocked(math.MaxUint64 - 8)
	d.maxDictBytes = origMax
	d.capacity = origCap
	d.mu.Unlock()
	if growErr != ErrDictFull {
		t.Fatalf("growLocked overflow = %v, want ErrDictFull", growErr)
	}

	// 4. Stale dictionary write_lock must time out cleanly instead of spinning forever.
	d.writeLockTimeout = 20 * time.Millisecond
	atomicU32At(d.buf, 24).Store(1) // simulate dead peer holding write_lock
	t0 := time.Now()
	_, lockErr := d.InternString("blocked-by-stale-lock")
	elapsed := time.Since(t0)
	if lockErr != ErrDictLockTimeout {
		t.Fatalf("stale write_lock InternString = %v, want ErrDictLockTimeout", lockErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stale write_lock took too long: %v", elapsed)
	}

	// Clear stale lock and verify normal writes recover.
	atomicU32At(d.buf, 24).Store(0)
	if _, err := d.InternString("recovered-after-unlock"); err != nil {
		t.Fatalf("InternString after unlocking = %v", err)
	}
}

// G-06: UTF-8 validation on encode, MetricRef invariants on encode & decode, and zero alignment padding in Codec 0x02.
func TestSecurityG06ProtocolValidationEncodeAndDecode(t *testing.T) {
	badUTF8 := "bad\xff\xfeutf8"

	// 1. UTF-8 validation on encode.
	if _, err := AppendLpStr(nil, badUTF8); err != ErrInvalidUTF8 {
		t.Fatalf("AppendLpStr(badUTF8) = %v, want ErrInvalidUTF8", err)
	}
	if _, err := AppendAnyValue(nil, StringValue(badUTF8)); err != ErrInvalidUTF8 {
		t.Fatalf("AppendAnyValue(badUTF8) = %v, want ErrInvalidUTF8", err)
	}
	if _, err := AppendTlvAttr(nil, Attr{KeyRef: 64, Value: StringValue(badUTF8)}); err != ErrInvalidUTF8 {
		t.Fatalf("AppendTlvAttr(badUTF8) = %v, want ErrInvalidUTF8", err)
	}
	if _, err := AppendSpanEvent(nil, &SpanEvent{
		EventKind: SpanEventAddLink,
		Links:     []LinkRecord{{TraceState: badUTF8}},
	}); err != ErrInvalidUTF8 {
		t.Fatalf("AppendSpanEvent(AddLink bad TraceState) = %v, want ErrInvalidUTF8", err)
	}
	if _, err := EncodeColumnarMetrics(nil, []Measurement{{
		MetricRef: 288, TimeUnixNano: vecT1,
		Attributes: []Attr{{KeyRef: 64, Value: StringValue(badUTF8)}},
	}}, MaxColumnarFrame); err != ErrInvalidUTF8 {
		t.Fatalf("EncodeColumnarMetrics(badUTF8) = %v, want ErrInvalidUTF8", err)
	}

	// EncodeDictString sanitizes invalid UTF-8 so shared memory always stays valid UTF-8.
	sanitized := EncodeDictString(nil, badUTF8)
	decStr, _, err := DecodeDictEntry(sanitized)
	if err != nil || !utf8.ValidString(decStr.String) {
		t.Fatalf("EncodeDictString sanitized decode failed: dec=%+v err=%v", decStr, err)
	}

	// Dictionary.InternString rejects invalid UTF-8 cleanly.
	w, err := CreateWriter(filepath.Join(t.TempDir(), "utf8.otlp"), DefaultConfig(PresetEdge2MiB))
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()
	if _, err := w.Dict().InternString(badUTF8); err != ErrInvalidUTF8 {
		t.Fatalf("Dict.InternString(badUTF8) = %v, want ErrInvalidUTF8", err)
	}

	// 2. MetricRef invariants on BOTH encode and decode.
	invalidMetrics := []struct {
		name string
		m    MetricRefEntry
	}{
		{"bad_temporality", MetricRefEntry{AggKind: AggKindSum, Temporality: 3}},
		{"bad_agg_flags", MetricRefEntry{AggKind: AggKindSum, Temporality: TemporalityCumulative, AggFlags: 0x08}},
		{"hist_nan_boundary", MetricRefEntry{AggKind: AggKindExplicitHistogram, ExplicitBoundaries: []float64{1.0, math.NaN(), 5.0}}},
		{"hist_dup_boundary", MetricRefEntry{AggKind: AggKindExplicitHistogram, ExplicitBoundaries: []float64{1.0, 1.0}}},
		{"hist_desc_boundary", MetricRefEntry{AggKind: AggKindExplicitHistogram, ExplicitBoundaries: []float64{5.0, 1.0}}},
		{"hist_neginf_boundary", MetricRefEntry{AggKind: AggKindExplicitHistogram, ExplicitBoundaries: []float64{math.Inf(-1), 1.0}}},
		{"exp_hist_nan_thresh", MetricRefEntry{AggKind: AggKindExponentialHistogram, ExpZeroThreshold: math.NaN()}},
		{"exp_hist_neg_thresh", MetricRefEntry{AggKind: AggKindExponentialHistogram, ExpZeroThreshold: -0.1}},
		{"summary_nan_q", MetricRefEntry{AggKind: AggKindSummary, SummaryQuantiles: []float64{math.NaN()}}},
		{"summary_neg_q", MetricRefEntry{AggKind: AggKindSummary, SummaryQuantiles: []float64{-0.01}}},
		{"summary_gt1_q", MetricRefEntry{AggKind: AggKindSummary, SummaryQuantiles: []float64{1.01}}},
		{"summary_non_monotonic_q", MetricRefEntry{AggKind: AggKindSummary, SummaryQuantiles: []float64{0.9, 0.5}}},
	}
	for _, tc := range invalidMetrics {
		t.Run("encode_"+tc.name, func(t *testing.T) {
			if _, err := EncodeDictMetricRef(nil, tc.m); err != ErrInvalidDictEntry {
				t.Fatalf("EncodeDictMetricRef(%s) = %v, want ErrInvalidDictEntry", tc.name, err)
			}
		})
	}

	// Verify AggFlagIsAsynchronous (0x04) round-trips cleanly while unknown bit 0x08 is rejected on decode.
	asyncGauge, err := EncodeDictMetricRef(nil, MetricRefEntry{
		AggKind: AggKindGauge, Temporality: TemporalityCumulative, AggFlags: AggFlagIsAsynchronous,
	})
	if err != nil {
		t.Fatalf("EncodeDictMetricRef async gauge: %v", err)
	}
	decAsync, _, err := DecodeDictEntry(asyncGauge)
	if err != nil {
		t.Fatalf("DecodeDictEntry async gauge: %v", err)
	}
	if decAsync.MetricRef.AggFlags != AggFlagIsAsynchronous {
		t.Fatalf("DecodeDictEntry async gauge AggFlags = 0x%x, want 0x%x", decAsync.MetricRef.AggFlags, AggFlagIsAsynchronous)
	}
	badAggFlags := append([]byte(nil), asyncGauge...)
	badAggFlags[8+26] = 0x08
	if _, _, err := DecodeDictEntry(badAggFlags); err != ErrInvalidDictEntry {
		t.Fatalf("DecodeDictEntry(agg_flags=0x08) = %v, want ErrInvalidDictEntry", err)
	}

	// Craft valid encoded MetricRefs and mutate bytes to verify DecodeDictEntry also enforces invariants.
	validHist, err := EncodeDictMetricRef(nil, MetricRefEntry{
		AggKind: AggKindExplicitHistogram, Temporality: TemporalityCumulative,
		ExplicitBoundaries: []float64{1.0, 5.0},
	})
	if err != nil {
		t.Fatalf("EncodeDictMetricRef valid hist: %v", err)
	}
	// Mutate temporality (payload[25] => entry[8+25] = entry[33]) to 3.
	badTemp := append([]byte(nil), validHist...)
	badTemp[33] = 3
	if _, _, err := DecodeDictEntry(badTemp); err != ErrInvalidDictEntry {
		t.Fatalf("DecodeDictEntry(temporality=3) = %v, want ErrInvalidDictEntry", err)
	}
	// Mutate second boundary (entry[8+36+8 .. 8+36+16]) to NaN.
	badHistNaN := append([]byte(nil), validHist...)
	binary.LittleEndian.PutUint64(badHistNaN[52:60], math.Float64bits(math.NaN()))
	if _, _, err := DecodeDictEntry(badHistNaN); err != ErrInvalidDictEntry {
		t.Fatalf("DecodeDictEntry(hist NaN) = %v, want ErrInvalidDictEntry", err)
	}
	// Mutate second boundary to 0.5 (not strictly increasing).
	badHistOrder := append([]byte(nil), validHist...)
	binary.LittleEndian.PutUint64(badHistOrder[52:60], math.Float64bits(0.5))
	if _, _, err := DecodeDictEntry(badHistOrder); err != ErrInvalidDictEntry {
		t.Fatalf("DecodeDictEntry(hist non-increasing) = %v, want ErrInvalidDictEntry", err)
	}

	validSum, err := EncodeDictMetricRef(nil, MetricRefEntry{
		AggKind: AggKindSummary, Temporality: TemporalityCumulative,
		SummaryQuantiles: []float64{0.5, 0.99},
	})
	if err != nil {
		t.Fatalf("EncodeDictMetricRef valid summary: %v", err)
	}
	badSummaryQ := append([]byte(nil), validSum...)
	binary.LittleEndian.PutUint64(badSummaryQ[52:60], math.Float64bits(1.5))
	if _, _, err := DecodeDictEntry(badSummaryQ); err != ErrInvalidDictEntry {
		t.Fatalf("DecodeDictEntry(summary q=1.5) = %v, want ErrInvalidDictEntry", err)
	}

	// 3. Reject non-zero alignment padding bytes in DecodeColumnarMetrics.
	// Single row with 1 inline int32 attribute:
	// Header(32) + values(8) + delta_ts(4) + row_flags(1) + 3 padding bytes before attr_key_refs(align 4).
	colPayload, err := EncodeColumnarMetrics(nil, []Measurement{{
		MetricRef: 288, TimeUnixNano: vecT1, IntValue: 7,
		Attributes: []Attr{{KeyRef: 64, Value: IntValue(1)}},
	}}, MaxColumnarFrame)
	if err != nil {
		t.Fatalf("EncodeColumnarMetrics: %v", err)
	}
	if _, err := DecodeColumnarMetrics(colPayload); err != nil {
		t.Fatalf("DecodeColumnarMetrics valid: %v", err)
	}
	// Offset 32 + 8 + 4 + 1 = 45 is the first alignment padding byte before attr_key_refs at 48.
	corruptedPad := append([]byte(nil), colPayload...)
	corruptedPad[45] = 0xAA
	if _, err := DecodeColumnarMetrics(corruptedPad); err != ErrInvalidFrame {
		t.Fatalf("DecodeColumnarMetrics(non-zero alignment padding) = %v, want ErrInvalidFrame", err)
	}
}

// G-07: Ring drain alignment/bounds checks & scratchPool oversized buffer non-retention.
func TestSecurityG07RingDrainBoundsAndScratchPoolCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "drain-bounds.otlp")
	cfg := Config{
		Metrics:               LaneConfig{NumSPSCShards: 1, SPSCShardCapacity: 4096, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		Traces:                LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		Logs:                  LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		InitialDictCapacity:   4096,
		EnableColumnarMetrics: false,
	}
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// 1. SPSC drain: corrupted unaligned head (head=3, tail=64) must return ErrInvalidFrame without panic.
	spsc := &w.metricsLane.spsc[0]
	spsc.head.Store(3)
	spsc.tail.Store(64)
	if _, err := spsc.drain(0, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("SPSC unaligned head drain = %v, want ErrInvalidFrame", err)
	}

	// SPSC drain: head near end of buffer (cap-4) must not OOB panic.
	spsc.head.Store(4092)
	spsc.tail.Store(4104)
	if _, err := spsc.drain(0, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("SPSC OOB head drain = %v, want ErrInvalidFrame", err)
	}

	// SPSC drain: CodecPadding extending past len(s.data).
	spsc.head.Store(4080)
	spsc.tail.Store(4144)
	binary.LittleEndian.PutUint32(spsc.data[4080:4084], 64)
	spsc.data[4084] = CodecPadding
	if _, err := spsc.drain(0, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("SPSC OOB padding drain = %v, want ErrInvalidFrame", err)
	}

	// 2. MPSC drain: corrupted unaligned head must return ErrInvalidFrame without panic.
	mpsc := w.logsLane.mpsc
	mpsc.head.Store(5)
	if _, err := mpsc.drain(0, false, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("MPSC unaligned head drain = %v, want ErrInvalidFrame", err)
	}

	// MPSC drain: CodecPadding extending past len(m.data).
	mpsc.head.Store(4080)
	mpsc.data[4084] = CodecPadding
	atomicI32At(mpsc.data, 4080).Store(64) // 4080 + 64 > 4096
	if _, err := mpsc.drain(0, false, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("MPSC OOB padding drain = %v, want ErrInvalidFrame", err)
	}

	// MPSC drain: math.MinInt32 tombstone must return ErrInvalidFrame safely.
	mpsc.head.Store(0)
	atomicI32At(mpsc.data, 0).Store(math.MinInt32)
	if _, err := mpsc.drain(0, true, func(Frame) error { return nil }); err != ErrInvalidFrame {
		t.Fatalf("MPSC MinInt32 tombstone drain = %v, want ErrInvalidFrame", err)
	}

	// 3. scratchPool must not retain buffers > 2 * maxScratch after oversized writes.
	hugeBody := make([]byte, 32*1024)
	for i := range hugeBody {
		hugeBody[i] = 'X'
	}
	err = w.WriteLogEvent(&LogEvent{
		ScopeRef: 256, TimeUnixNano: vecT1, SeverityNumber: 9,
		HasBody: true, Body: StringValue(string(hugeBody)),
	})
	if err != ErrMessageTooLarge {
		t.Fatalf("oversized WriteLogEvent = %v, want ErrMessageTooLarge", err)
	}
	for i := 0; i < 8; i++ {
		bp := w.scratchPool.Get().(*[]byte)
		if cap(*bp) > 2*int(w.maxScratch) {
			t.Fatalf("scratchPool retained oversized buffer: cap=%d > 2*maxScratch=%d", cap(*bp), 2*int(w.maxScratch))
		}
		w.scratchPool.Put(bp)
	}
}
