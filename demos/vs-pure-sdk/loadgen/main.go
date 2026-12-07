// High-precision HTTP load generator for head-to-head OTLP-MMAP v2 vs Traditional OTel SDK benchmarks.
//
// Supports two controlled workload modes:
//   - saturation : closed-loop concurrent workers sending requests as fast as possible (max RPS)
//   - fixed-rate : paced open-loop load sending a target aggregate RPS for apples-to-apples CPU/RAM/latency comparison
//
// Alternates /hello and /fib?n=15 (50/50 mix) using persistent HTTP/1.1 keep-alive connections.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Result struct {
	Target          string  `json:"target"`
	Mode            string  `json:"mode"`
	Concurrency     int     `json:"concurrency"`
	TargetRPS       float64 `json:"target_rps"`
	WarmupSecs      float64 `json:"warmup_secs"`
	DurationSecs    float64 `json:"duration_secs"`
	TotalRequests   int64   `json:"total_requests"`
	SuccessRequests int64   `json:"success_requests"`
	ErrorRequests   int64   `json:"error_requests"`
	ThroughputRPS   float64 `json:"throughput_rps"`
	LatencyMeanMs   float64 `json:"latency_mean_ms"`
	LatencyP50Ms    float64 `json:"latency_p50_ms"`
	LatencyP95Ms    float64 `json:"latency_p95_ms"`
	LatencyP99Ms    float64 `json:"latency_p99_ms"`
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	target := flag.String("target", "http://127.0.0.1:8080", "Base target URL (no trailing slash)")
	mode := flag.String("mode", "saturation", "Load mode: saturation | fixed-rate")
	concurrency := flag.Int("concurrency", 16, "Number of concurrent HTTP workers")
	rps := flag.Float64("rps", 0, "Aggregate target RPS (only used when mode=fixed-rate)")
	warmup := flag.Duration("warmup", 5*time.Second, "Warmup duration (not counted in stats)")
	duration := flag.Duration("duration", 20*time.Second, "Measured duration")
	fibN := flag.Int("fib-n", 15, "Fibonacci N for /fib?n=<N>")
	flag.Parse()

	urls := []string{
		fmt.Sprintf("%s/hello", *target),
		fmt.Sprintf("%s/fib?n=%d", *target, *fibN),
	}

	transport := &http.Transport{
		MaxIdleConns:        *concurrency * 2,
		MaxIdleConnsPerHost: *concurrency * 2,
		MaxConnsPerHost:     *concurrency * 2,
		IdleConnTimeout:     60 * time.Second,
		DisableCompression:  true,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   10 * time.Second,
	}

	// Wait for /health up to 30s
	healthURL := fmt.Sprintf("%s/health", *target)
	ready := false
	for i := 0; i < 150; i++ {
		resp, err := client.Get(healthURL)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == 200 {
				ready = true
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !ready {
		fmt.Fprintf(os.Stderr, "ERROR: target %s did not become healthy\n", healthURL)
		os.Exit(1)
	}

	var measuring atomic.Bool
	var stop atomic.Bool
	var totalReqs atomic.Int64
	var okReqs atomic.Int64
	var errReqs atomic.Int64

	perWorkerLatencies := make([][]float64, *concurrency)
	var wg sync.WaitGroup

	// Optional fixed-rate pacing channel
	var tokens chan struct{}
	if *mode == "fixed-rate" && *rps > 0 {
		tokens = make(chan struct{}, max(64, *concurrency*4))
		go func() {
			interval := time.Duration(float64(time.Second) / (*rps))
			next := time.Now()
			for !stop.Load() {
				next = next.Add(interval)
				sleep := time.Until(next)
				if sleep > 0 {
					time.Sleep(sleep)
				}
				select {
				case tokens <- struct{}{}:
				default:
					// If target falls behind fixed rate, don't deadlock pacer
				}
			}
		}()
	}

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			lats := make([]float64, 0, 16384)
			seq := workerID
			for !stop.Load() {
				if tokens != nil {
					select {
					case <-tokens:
					case <-time.After(100 * time.Millisecond):
						continue
					}
					if stop.Load() {
						break
					}
				}
				u := urls[seq%len(urls)]
				seq++
				t0 := time.Now()
				resp, err := client.Get(u)
				var status int
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					status = resp.StatusCode
				}
				dtMs := float64(time.Since(t0).Nanoseconds()) / 1e6
				if measuring.Load() {
					totalReqs.Add(1)
					if err == nil && status == 200 {
						okReqs.Add(1)
						lats = append(lats, dtMs)
					} else {
						errReqs.Add(1)
					}
				}
			}
			perWorkerLatencies[workerID] = lats
		}(w)
	}

	// Warmup phase
	if *warmup > 0 {
		time.Sleep(*warmup)
	}

	// Signal start of measurement window on stderr so outer harness can snapshot cgroups cleanly
	fmt.Fprintln(os.Stderr, "MEASURE_START")
	measureStart := time.Now()
	measuring.Store(true)
	time.Sleep(*duration)
	measuring.Store(false)
	actualDur := time.Since(measureStart).Seconds()
	fmt.Fprintln(os.Stderr, "MEASURE_END")

	stop.Store(true)
	wg.Wait()

	// Merge and sort latencies
	totalSamples := 0
	for _, s := range perWorkerLatencies {
		totalSamples += len(s)
	}
	allLats := make([]float64, 0, totalSamples)
	var sumMs float64
	for _, s := range perWorkerLatencies {
		for _, v := range s {
			allLats = append(allLats, v)
			sumMs += v
		}
	}
	sort.Float64s(allLats)

	meanMs := 0.0
	if len(allLats) > 0 {
		meanMs = sumMs / float64(len(allLats))
	}

	res := Result{
		Target:          *target,
		Mode:            *mode,
		Concurrency:     *concurrency,
		TargetRPS:       *rps,
		WarmupSecs:      warmup.Seconds(),
		DurationSecs:    actualDur,
		TotalRequests:   totalReqs.Load(),
		SuccessRequests: okReqs.Load(),
		ErrorRequests:   errReqs.Load(),
		ThroughputRPS:   float64(okReqs.Load()) / actualDur,
		LatencyMeanMs:   math.Round(meanMs*1000) / 1000,
		LatencyP50Ms:    math.Round(percentile(allLats, 50)*1000) / 1000,
		LatencyP95Ms:    math.Round(percentile(allLats, 95)*1000) / 1000,
		LatencyP99Ms:    math.Round(percentile(allLats, 99)*1000) / 1000,
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)
}
