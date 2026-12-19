package otel

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

func drainMeasurements(t *testing.T, w *mmap.Writer) []mmap.Measurement {
	t.Helper()
	var rows []mmap.Measurement
	_, err := w.DrainAllMetrics(func(f mmap.Frame) error {
		if f.CodecID == mmap.CodecColumnarSoA {
			b, err := mmap.DecodeColumnarMetrics(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, b.Rows...)
		} else {
			m, err := mmap.DecodeMeasurement(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, m)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllMetrics: %v", err)
	}
	return rows
}

func TestAsyncObservableCounterCumulativeToDelta(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async-counter.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("async.test")

	intSeq := []int64{10, 10, 15, 12, -5, 20}
	intIdx := 0
	iCnt, err := m.Int64ObservableCounter("test.obs.int_counter",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if intIdx < len(intSeq) {
				o.Observe(intSeq[intIdx])
				intIdx++
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("Int64ObservableCounter: %v", err)
	}

	floatSeq := []float64{1.5, 1.5, 4.0, 3.0, math.NaN(), math.Inf(1), -1.0, 6.25}
	floatIdx := 0
	fCnt, err := m.Float64ObservableCounter("test.obs.float_counter",
		metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
			if floatIdx < len(floatSeq) {
				o.Observe(floatSeq[floatIdx])
				floatIdx++
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("Float64ObservableCounter: %v", err)
	}

	intRef := iCnt.(*int64ObservableCounter).metricRef
	floatRef := fCnt.(*float64ObservableCounter).metricRef

	passes := len(floatSeq)
	for i := 0; i < passes; i++ {
		if err := p.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}

	rows := drainMeasurements(t, p.Writer())
	var intDeltas []int64
	var floatDeltas []float64
	for _, r := range rows {
		switch r.MetricRef {
		case intRef:
			intDeltas = append(intDeltas, r.IntValue)
		case floatRef:
			floatDeltas = append(floatDeltas, r.DoubleValue)
		}
	}

	wantInt := []int64{10, 0, 5, 5}
	if len(intDeltas) != len(wantInt) {
		t.Fatalf("int deltas = %v, want %v", intDeltas, wantInt)
	}
	var intSum int64
	for i := range wantInt {
		if intDeltas[i] != wantInt[i] {
			t.Fatalf("int deltas[%d] = %d, want %d (all=%v)", i, intDeltas[i], wantInt[i], intDeltas)
		}
		intSum += intDeltas[i]
	}
	if intSum != 20 {
		t.Fatalf("aggregated int counter sum = %d, want 20", intSum)
	}

	wantFloat := []float64{1.5, 0.0, 2.5, 2.25}
	if len(floatDeltas) != len(wantFloat) {
		t.Fatalf("float deltas = %v, want %v", floatDeltas, wantFloat)
	}
	var floatSum float64
	for i := range wantFloat {
		if math.Abs(floatDeltas[i]-wantFloat[i]) > 1e-9 {
			t.Fatalf("float deltas[%d] = %v, want %v (all=%v)", i, floatDeltas[i], wantFloat[i], floatDeltas)
		}
		floatSum += floatDeltas[i]
	}
	if math.Abs(floatSum-6.25) > 1e-9 {
		t.Fatalf("aggregated float counter sum = %v, want 6.25", floatSum)
	}
}

func TestAsyncObservableUpDownCounterSignedDeltas(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async-updown.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("async.test")

	intSeq := []int64{10, 14, 9, 9, -3}
	intIdx := 0
	iUD, err := m.Int64ObservableUpDownCounter("test.obs.int_updown",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if intIdx < len(intSeq) {
				o.Observe(intSeq[intIdx])
				intIdx++
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("Int64ObservableUpDownCounter: %v", err)
	}

	floatSeq := []float64{10.0, 14.5, 9.25, 9.25, math.NaN(), math.Inf(-1), -2.0}
	floatIdx := 0
	fUD, err := m.Float64ObservableUpDownCounter("test.obs.float_updown",
		metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
			if floatIdx < len(floatSeq) {
				o.Observe(floatSeq[floatIdx])
				floatIdx++
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("Float64ObservableUpDownCounter: %v", err)
	}

	intRef := iUD.(*int64ObservableUpDownCounter).metricRef
	floatRef := fUD.(*float64ObservableUpDownCounter).metricRef

	for i := 0; i < len(floatSeq); i++ {
		if err := p.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}

	rows := drainMeasurements(t, p.Writer())
	var intDeltas []int64
	var floatDeltas []float64
	for _, r := range rows {
		switch r.MetricRef {
		case intRef:
			intDeltas = append(intDeltas, r.IntValue)
		case floatRef:
			floatDeltas = append(floatDeltas, r.DoubleValue)
		}
	}

	wantInt := []int64{10, 4, -5, 0, -12}
	if len(intDeltas) != len(wantInt) {
		t.Fatalf("int updown deltas = %v, want %v", intDeltas, wantInt)
	}
	var intSum int64
	for i := range wantInt {
		if intDeltas[i] != wantInt[i] {
			t.Fatalf("int updown deltas[%d] = %d, want %d", i, intDeltas[i], wantInt[i])
		}
		intSum += intDeltas[i]
	}
	if intSum != -3 {
		t.Fatalf("aggregated int updown sum = %d, want -3", intSum)
	}

	wantFloat := []float64{10.0, 4.5, -5.25, 0.0, -11.25}
	if len(floatDeltas) != len(wantFloat) {
		t.Fatalf("float updown deltas = %v, want %v", floatDeltas, wantFloat)
	}
	var floatSum float64
	for i := range wantFloat {
		if math.Abs(floatDeltas[i]-wantFloat[i]) > 1e-9 {
			t.Fatalf("float updown deltas[%d] = %v, want %v", i, floatDeltas[i], wantFloat[i])
		}
		floatSum += floatDeltas[i]
	}
	if math.Abs(floatSum-(-2.0)) > 1e-9 {
		t.Fatalf("aggregated float updown sum = %v, want -2.0", floatSum)
	}
}

func TestAsyncBatchCallbackMultiSeriesAndRawGauges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async-batch.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("async.batch")
	obsCnt, err := m.Int64ObservableCounter("batch.counter")
	if err != nil {
		t.Fatalf("Int64ObservableCounter: %v", err)
	}
	obsUD, err := m.Int64ObservableUpDownCounter("batch.updown")
	if err != nil {
		t.Fatalf("Int64ObservableUpDownCounter: %v", err)
	}
	obsIGauge, err := m.Int64ObservableGauge("batch.int_gauge")
	if err != nil {
		t.Fatalf("Int64ObservableGauge: %v", err)
	}
	obsFGauge, err := m.Float64ObservableGauge("batch.float_gauge")
	if err != nil {
		t.Fatalf("Float64ObservableGauge: %v", err)
	}

	setA := attribute.NewSet(attribute.String("pool", "a"))
	setB := attribute.NewSet(attribute.String("pool", "b"))

	step := 0
	reg, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		switch step {
		case 0:
			o.ObserveInt64(obsCnt, 100, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsCnt, 50, metric.WithAttributeSet(setB))
			o.ObserveInt64(obsUD, 10, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsUD, 20, metric.WithAttributeSet(setB))
			o.ObserveInt64(obsIGauge, 10, metric.WithAttributeSet(setA))
			o.ObserveFloat64(obsFGauge, 1.5, metric.WithAttributeSet(setA))
		case 1:
			o.ObserveInt64(obsCnt, 100, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsCnt, 75, metric.WithAttributeSet(setB))
			o.ObserveInt64(obsUD, 14, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsUD, 15, metric.WithAttributeSet(setB))
			o.ObserveInt64(obsIGauge, 14, metric.WithAttributeSet(setA))
			o.ObserveFloat64(obsFGauge, 2.5, metric.WithAttributeSet(setA))
		case 2:
			o.ObserveInt64(obsCnt, 120, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsCnt, 70, metric.WithAttributeSet(setB)) // regression rejected
			o.ObserveInt64(obsUD, 9, metric.WithAttributeSet(setA))
			o.ObserveInt64(obsUD, 15, metric.WithAttributeSet(setB))
			o.ObserveInt64(obsIGauge, 9, metric.WithAttributeSet(setA))
			o.ObserveFloat64(obsFGauge, 0.75, metric.WithAttributeSet(setA))
		}
		step++
		return nil
	}, obsCnt, obsUD, obsIGauge, obsFGauge)
	if err != nil {
		t.Fatalf("RegisterCallback: %v", err)
	}

	for i := 0; i < 3; i++ {
		if err := p.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}
	_ = reg.Unregister()

	refA, err := p.attrSets.InternSet(setA)
	if err != nil {
		t.Fatalf("InternSet(setA): %v", err)
	}
	refB, err := p.attrSets.InternSet(setB)
	if err != nil {
		t.Fatalf("InternSet(setB): %v", err)
	}

	cntRef := obsCnt.(*int64ObservableCounter).metricRef
	udRef := obsUD.(*int64ObservableUpDownCounter).metricRef
	iGaugeRef := obsIGauge.(*int64ObservableGauge).metricRef
	fGaugeRef := obsFGauge.(*float64ObservableGauge).metricRef

	rows := drainMeasurements(t, p.Writer())
	cntSums := map[uint32]int64{}
	udSums := map[uint32]int64{}
	var iGaugeVals []int64
	var fGaugeVals []float64
	for _, r := range rows {
		switch r.MetricRef {
		case cntRef:
			cntSums[r.AttrSetRef] += r.IntValue
		case udRef:
			udSums[r.AttrSetRef] += r.IntValue
		case iGaugeRef:
			iGaugeVals = append(iGaugeVals, r.IntValue)
		case fGaugeRef:
			fGaugeVals = append(fGaugeVals, r.DoubleValue)
		}
	}

	if cntSums[refA] != 120 || cntSums[refB] != 75 {
		t.Fatalf("counter sums by attrSetRef: a=%d b=%d, want 120, 75", cntSums[refA], cntSums[refB])
	}
	if udSums[refA] != 9 || udSums[refB] != 15 {
		t.Fatalf("updown sums by attrSetRef: a=%d b=%d, want 9, 15", udSums[refA], udSums[refB])
	}

	wantIGauge := []int64{10, 14, 9}
	if len(iGaugeVals) != len(wantIGauge) || iGaugeVals[0] != 10 || iGaugeVals[1] != 14 || iGaugeVals[2] != 9 {
		t.Fatalf("int gauge values = %v, want %v", iGaugeVals, wantIGauge)
	}
	wantFGauge := []float64{1.5, 2.5, 0.75}
	if len(fGaugeVals) != len(wantFGauge) || fGaugeVals[0] != 1.5 || fGaugeVals[1] != 2.5 || fGaugeVals[2] != 0.75 {
		t.Fatalf("float gauge values = %v, want %v", fGaugeVals, wantFGauge)
	}
}

func TestAsyncBoundedSeriesCapAndConcurrentFlushRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async-cap-race.otlp")
	cfg := mmap.DefaultConfig(mmap.PresetStandard8MiB)
	cfg.MaxAttrSetCache = 64
	p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("async.cap")
	overflow := 50
	obsCnt, err := m.Int64ObservableCounter("test.obs.bounded")
	if err != nil {
		t.Fatalf("Int64ObservableCounter: %v", err)
	}

	// Direct observation past maxTrackedAsyncSeries to verify G-04 cap & drop counter.
	target := obsCnt.(*int64ObservableCounter)
	for i := 0; i < maxTrackedAsyncSeries+overflow; i++ {
		target.observeInt64(1, attribute.NewSet(attribute.String("series", fmt.Sprintf("s-%d", i))))
		if i&255 == 255 {
			_ = p.Writer().Flush()
			_, _ = p.Writer().DrainAllMetrics(func(mmap.Frame) error { return nil })
		}
	}

	if got := len(target.delta.last); got != maxTrackedAsyncSeries {
		t.Fatalf("tracked async series = %d, want %d", got, maxTrackedAsyncSeries)
	}
	if drops := p.Writer().MetricsDroppedFrames(); drops < uint64(overflow) {
		t.Fatalf("MetricsDroppedFrames = %d, want >= %d", drops, overflow)
	}

	// Concurrent Flush() calls on shared observable counter must be -race clean.
	raceCnt, err := m.Float64ObservableUpDownCounter("test.obs.race",
		metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
			o.Observe(42.5, metric.WithAttributes(attribute.String("k", "v")))
			return nil
		}),
	)
	if err != nil || raceCnt == nil {
		t.Fatalf("Float64ObservableUpDownCounter: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_ = p.Flush()
			}
		}()
	}
	wg.Wait()
}
