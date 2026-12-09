package mmap

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestRingHybridAndPureMPSCStress(t *testing.T) {
	for _, numSPSC := range []uint32{0, 4} {
		t.Run(fmt.Sprintf("SPSC_%d", numSPSC), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "stress.otlp")
			cfg := Config{
				Metrics:               LaneConfig{NumSPSCShards: numSPSC, SPSCShardCapacity: 16384, MPSCCapacity: 65536, MaxFrameSize: 1024, DefaultCodec: 1},
				Traces:                LaneConfig{NumSPSCShards: numSPSC, SPSCShardCapacity: 16384, MPSCCapacity: 65536, MaxFrameSize: 1024, DefaultCodec: 1},
				Logs:                  LaneConfig{NumSPSCShards: numSPSC, SPSCShardCapacity: 16384, MPSCCapacity: 65536, MaxFrameSize: 1024, DefaultCodec: 1},
				InitialDictCapacity:   16384,
				EnableFutexWakeup:     true,
				EnableColumnarMetrics: false,
				EnableAttrSetDict:     true,
			}
			w, err := CreateWriter(path, cfg)
			if err != nil {
				t.Fatalf("CreateWriter: %v", err)
			}
			defer func() { _ = w.Close() }()

			const goroutines = 12
			const perG = 250
			const totalExpected = goroutines * perG

			var received atomic.Int64
			stopConsumer := make(chan struct{})
			consumerDone := make(chan struct{})
			go func() {
				defer close(consumerDone)
				for {
					n, err := w.DrainAllMetrics(func(f Frame) error {
						m, err := DecodeMeasurement(f.Payload)
						if err != nil {
							return err
						}
						if m.MetricRef != 288 {
							return fmt.Errorf("unexpected metric ref %d", m.MetricRef)
						}
						received.Add(1)
						return nil
					})
					if err != nil {
						t.Errorf("DrainAllMetrics error: %v", err)
						return
					}
					select {
					case <-stopConsumer:
						if n == 0 {
							return
						}
					default:
						if n == 0 {
							time.Sleep(100 * time.Microsecond)
						}
					}
				}
			}()

			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(gid int) {
					defer wg.Done()
					for i := 0; i < perG; i++ {
						m := Measurement{
							MetricRef:    288,
							TimeUnixNano: vecT1 + uint64(gid*1000+i),
							IntValue:     int64(i),
						}
						for {
							err := w.WriteMeasurementDirect(&m)
							if err == nil {
								break
							}
							if err == ErrRingFull {
								time.Sleep(50 * time.Microsecond)
								continue
							}
							t.Errorf("WriteMeasurementDirect: %v", err)
							return
						}
					}
				}(g)
			}
			wg.Wait()
			close(stopConsumer)
			<-consumerDone

			if got := received.Load(); got != totalExpected {
				t.Fatalf("received = %d, want %d (dropped=%d)", got, totalExpected, w.DroppedFrames())
			}
		})
	}
}

func TestMPSCTombstoneRecoveryAndL1Zeroing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tombstone.otlp")
	cfg := Config{
		Metrics:               LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1, TombstoneTimeoutMs: 15},
		Traces:                LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		Logs:                  LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		InitialDictCapacity:   4096,
		EnableColumnarMetrics: false,
	}
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Simulate a dead producer leaving a 32-byte negative-length reservation at offset 0.
	mpsc := w.metricsLane.mpsc
	mpsc.tail.Store(32)
	atomicI32At(mpsc.data, 0).Store(-32)

	// Write a valid committed frame immediately after the stalled reservation (at offset 32).
	m := Measurement{MetricRef: 288, TimeUnixNano: vecT1, IntValue: 99}
	if err := w.WriteMeasurementDirect(&m); err != nil {
		t.Fatalf("WriteMeasurementDirect: %v", err)
	}

	// First drain before timeout must NOT skip the in-flight reservation.
	gotCount := 0
	n, err := mpsc.drain(0, false, func(f Frame) error {
		gotCount++
		return nil
	})
	if err != nil || n != 0 || gotCount != 0 {
		t.Fatalf("expected 0 drained before tombstone timeout, got n=%d err=%v", n, err)
	}

	// Wait past tombstone timeout (15ms) -> must skip tombstone AND drain subsequent frame!
	time.Sleep(25 * time.Millisecond)
	var decodedVal int64
	n, err = mpsc.drain(0, false, func(f Frame) error {
		dm, err := DecodeMeasurement(f.Payload)
		if err != nil {
			return err
		}
		decodedVal = dm.IntValue
		return nil
	})
	if err != nil || n != 1 || decodedVal != 99 {
		t.Fatalf("expected tombstone skip + 1 frame val=99, got n=%d val=%d err=%v", n, decodedVal, err)
	}

	// Verify mandatory L1-hot batch zeroing cleared drained bytes [0..head).
	head := int(mpsc.head.Load())
	for i := 0; i < head; i++ {
		if mpsc.data[i] != 0 {
			t.Fatalf("byte %d not zeroed after MPSC drain: got 0x%02x", i, mpsc.data[i])
		}
	}
}

func TestSecurityBoundsDropAndSplitNoDictSpill(t *testing.T) {
	path := filepath.Join(t.TempDir(), "security.otlp")
	cfg := Config{
		Metrics:               LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		Traces:                LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		Logs:                  LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 256, DefaultCodec: 1},
		InitialDictCapacity:   4096,
		MaxDictBytes:          8192,
		EnableColumnarMetrics: false,
	}
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	kRef, err := w.Dict().InternString("payload")
	if err != nil {
		t.Fatalf("InternString: %v", err)
	}
	dictEndBefore := w.Dict().End()

	// 1. Oversized LogEvent (> 256 B) must be dropped with counters incremented and ZERO dict growth.
	bigBody := make([]byte, 300)
	for i := range bigBody {
		bigBody[i] = 'A'
	}
	err = w.WriteLogEvent(&LogEvent{
		ScopeRef: 256, TimeUnixNano: vecT1, SeverityNumber: 9,
		HasBody: true, Body: StringValue(string(bigBody)),
	})
	if err != ErrMessageTooLarge {
		t.Fatalf("expected ErrMessageTooLarge, got %v", err)
	}
	if w.LogsDroppedFrames() != 1 || w.DroppedFrames() != 1 || w.DroppedBytes() == 0 {
		t.Fatalf("drop counters not updated: logs=%d total=%d bytes=%d", w.LogsDroppedFrames(), w.DroppedFrames(), w.DroppedBytes())
	}
	if w.Dict().End() != dictEndBefore {
		t.Fatalf("oversized frame spilled into dictionary! before=%d after=%d", dictEndBefore, w.Dict().End())
	}

	// 2. Oversized UpdateAttributes with many attrs MUST split into multiple frames cleanly!
	var attrs []Attr
	for i := 0; i < 20; i++ {
		attrs = append(attrs, Attr{KeyRef: uint64(kRef), Value: StringValue("0123456789ABCDEF")})
	}
	ev := SpanEvent{
		EventKind:  SpanEventUpdateAttributes,
		ScopeRef:   256,
		TraceID:    vecTraceID,
		SpanID:     vecSpanID,
		Attributes: attrs,
	}
	if err := w.WriteSpanEvent(&ev); err != nil {
		t.Fatalf("expected UpdateAttributes split to succeed, got %v", err)
	}
	var totalSplitAttrs, splitFrames int
	_, err = w.DrainAllTraces(func(f Frame) error {
		de, err := DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		splitFrames++
		totalSplitAttrs += len(de.Attributes)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	if splitFrames < 2 || totalSplitAttrs != 20 {
		t.Fatalf("expected split across >=2 frames with 20 total attrs, got frames=%d attrs=%d", splitFrames, totalSplitAttrs)
	}
}

func TestDictionaryGrowthAndBudget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dictgrow.otlp")
	cfg := Config{
		Metrics:             LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		Traces:              LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		Logs:                LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		InitialDictCapacity: 4096,
		MaxDictBytes:        16384,
	}
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Grow past initial 4096 B across multiple pages, verifying readability after remap.
	var refs []uint32
	for i := 0; i < 150; i++ {
		s := fmt.Sprintf("dynamic.key.number.%04d.padding.string.for.growth", i)
		ref, err := w.Dict().InternString(s)
		if err != nil {
			t.Fatalf("InternString %d failed before budget: %v", i, err)
		}
		refs = append(refs, ref)
	}
	if w.Dict().End() <= 4096 {
		t.Fatalf("expected dictionary to grow past 4096 B, end=%d", w.Dict().End())
	}
	e, err := w.Dict().ReadEntry(refs[0])
	if err != nil || e.Kind != DictKindString || e.String != "dynamic.key.number.0000.padding.string.for.growth" {
		t.Fatalf("ReadEntry(first) after remap failed: e=%+v err=%v", e, err)
	}
	eLast, err := w.Dict().ReadEntry(refs[len(refs)-1])
	if err != nil || eLast.Kind != DictKindString {
		t.Fatalf("ReadEntry(last) after remap failed: e=%+v err=%v", eLast, err)
	}

	// Eventually hit MaxDictBytes cleanly with ErrDictFull (zero panic).
	var hitFull bool
	for i := 150; i < 2000; i++ {
		_, err := w.Dict().InternString(fmt.Sprintf("overflow.key.%06d.xxxxxxxxxxxxxxxxxxxxxxxxxxxx", i))
		if err == ErrDictFull {
			hitFull = true
			break
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if !hitFull {
		t.Fatalf("expected ErrDictFull when exceeding MaxDictBytes=%d", cfg.MaxDictBytes)
	}
}

func TestWakeupFutexAndUDSDoorbell(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wake.otlp")
	sockPath := path + ".sock"

	// Bind a test AF_UNIX SOCK_DGRAM receiver simulating a collector doorbell.
	srvFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	defer func() { _ = unix.Close(srvFD) }()
	if err := unix.Bind(srvFD, &unix.SockaddrUnix{Name: sockPath}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.EnableFutexWakeup = true
	cfg.EnableUDSDoorbell = true
	cfg.EnableColumnarMetrics = false
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Simulate sleeping collector.
	w.hdrAtomics.waitState.Store(WaitStateSleeping)
	if err := w.WriteMeasurementDirect(&Measurement{MetricRef: 288, TimeUnixNano: vecT1, IntValue: 1}); err != nil {
		t.Fatalf("WriteMeasurementDirect: %v", err)
	}

	if got := w.hdrAtomics.waitState.Load(); got != WaitStateRunning {
		t.Fatalf("wait_state = %d, want RUNNING (0)", got)
	}
	if got := w.hdrAtomics.wakeEpoch.Load(); got != 1 {
		t.Fatalf("wake_epoch = %d, want 1", got)
	}

	var buf [8]byte
	n, _, err := unix.Recvfrom(srvFD, buf[:], unix.MSG_DONTWAIT)
	if err != nil || n != 1 {
		t.Fatalf("expected 1-byte UDS doorbell datagram, got n=%d err=%v", n, err)
	}
}
