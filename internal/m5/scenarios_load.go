package m5

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
)

func scenarioSingleCheckP99(h *Harness) ScenarioResult {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	rules := `  - id: single-check
    identity: user
    capacity: 1000000000
    refill_rate: 1
    scope: local
    mode: enforce
`
	cfg := buildGatewayConfig("gateway-bench", 1, 100*time.Millisecond, 0, 0, rules)
	inst := newSimInstance(clk, newConfigSource(cfg).Read, nil, "gateway-bench")
	req := newIPRequest("203.0.113.10", "/")
	req.Header.Set("Authorization", "Bearer bench-user")

	iterations := h.Scale.BenchmarkIterations
	if iterations < 100 {
		iterations = 100
	}
	warmup := iterations / 10
	if warmup > 5_000 {
		warmup = 5_000
	}
	for i := 0; i < warmup; i++ {
		if status := serveRequest(inst.handler, inst.rec, req); status != http.StatusOK {
			return failResult(fmt.Errorf("warmup request %d status = %d, want 200", i+1, status))
		}
	}

	durations := make([]time.Duration, 0, iterations)
	var total time.Duration
	for i := 0; i < iterations; i++ {
		start := time.Now()
		status := serveRequest(inst.handler, inst.rec, req)
		elapsed := time.Since(start)
		if status != http.StatusOK {
			return failResult(fmt.Errorf("benchmark request %d status = %d, want 200", i+1, status))
		}
		durations = append(durations, elapsed)
		total += elapsed
	}
	p99 := p99Of(durations)
	mean := total / time.Duration(iterations)
	limit := h.Thresholds.CheckP99Max
	return newResult(
		measure("p99_added_overhead", float64(p99)/float64(time.Millisecond), "ms",
			fmt.Sprintf("<= %.3f ms", float64(limit)/float64(time.Millisecond)), p99 <= limit,
			fmt.Sprintf("proposed target is p99 < 1ms across %d checks", iterations)),
		measure("mean_added_overhead", float64(mean)/float64(time.Millisecond), "ms",
			"recorded", true, ""),
		measure("iterations", float64(iterations), "checks", "recorded", true, ""),
	)
}

func scenarioSustainedPeakRPS(h *Harness) ScenarioResult {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	rules := `  - id: sustained-load
    identity: ip
    capacity: 1000000000
    refill_rate: 1
    scope: local
    mode: enforce
`
	cfg := buildGatewayConfig("gateway-sustained", 1, 100*time.Millisecond, 0, 0, rules)
	inst := newSimInstance(clk, newConfigSource(cfg).Read, nil, "gateway-sustained")

	requests := h.Scale.SustainedRequests
	if requests < 1 {
		requests = 1
	}
	workers := h.Scale.SustainedWorkers
	if workers < 1 {
		workers = 1
	}
	if workers > requests {
		workers = requests
	}
	perWorker := requests / workers
	remainder := requests % workers

	workerDurations := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	var allowed atomic.Int64
	var rejected atomic.Int64
	var errorsCount atomic.Int64
	startCh := make(chan struct{})
	for w := 0; w < workers; w++ {
		count := perWorker
		if w < remainder {
			count++
		}
		workerDurations[w] = make([]time.Duration, 0, count)
		wg.Add(1)
		go func(worker, count int) {
			defer wg.Done()
			req := newIPRequest(uniqueIPv4(100_000+worker), "/")
			rec := newFastRecorder()
			<-startCh
			for i := 0; i < count; i++ {
				start := time.Now()
				status := serveRequest(inst.handler, rec, req)
				workerDurations[worker] = append(workerDurations[worker], time.Since(start))
				switch status {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					rejected.Add(1)
				default:
					errorsCount.Add(1)
				}
			}
		}(w, count)
	}
	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(start)

	allDurations := make([]time.Duration, 0, requests)
	for _, durations := range workerDurations {
		allDurations = append(allDurations, durations...)
	}
	p99 := p99Of(allDurations)
	rps := float64(allowed.Load()+rejected.Load()) / elapsed.Seconds()
	minRPS := h.Thresholds.MinSustainedRPS
	latencyLimit := h.Thresholds.CheckP99Max
	return newResult(
		measure("throughput", rps, "req/s", fmt.Sprintf(">= %.0f req/s", minRPS), rps >= minRPS,
			fmt.Sprintf("%d requests on %d workers", requests, workers)),
		measure("p99_latency", float64(p99)/float64(time.Millisecond), "ms",
			fmt.Sprintf("<= %.3f ms", float64(latencyLimit)/float64(time.Millisecond)), p99 <= latencyLimit, ""),
		measure("allowed_requests", float64(allowed.Load()), "requests", "recorded", true, ""),
		measure("rejected_requests", float64(rejected.Load()), "requests", "recorded", true, ""),
		measure("errors", float64(errorsCount.Load()), "requests", "= 0", errorsCount.Load() == 0, ""),
	)
}

func scenarioUniqueKeys1M(h *Harness) ScenarioResult {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	const bucketCap = 100_000
	rules := localRuleYAML("unique-keys", 2, 1)
	cfg := buildGatewayConfig("gateway-unique", 1, 100*time.Millisecond, bucketCap, 0, rules)
	inst := newSimInstance(clk, newConfigSource(cfg).Read, nil, "gateway-unique")

	keys := h.Scale.UniqueKeys
	if keys < 1 {
		keys = 1
	}
	before := heapAllocAfterGC()
	req := newIPRequest("10.0.0.0", "/")
	var errorsCount int64
	var allowed, rejected int64
	start := time.Now()
	for i := 0; i < keys; i++ {
		req.RemoteAddr = uniqueIPv4(i) + ":12345"
		status := serveRequest(inst.handler, inst.rec, req)
		switch status {
		case http.StatusOK:
			allowed++
		case http.StatusTooManyRequests:
			rejected++
		default:
			errorsCount++
		}
	}
	elapsed := time.Since(start)
	stats := inst.gateway.Stats()
	after := heapAllocAfterGC()
	runtime.KeepAlive(inst)

	active := stats.ActiveBuckets
	var heapDelta uint64
	if after > before {
		heapDelta = after - before
	}
	var heapPerBucket float64
	if active > 0 {
		heapPerBucket = float64(heapDelta) / float64(active)
	}
	expectedEvictions := 0
	if keys > bucketCap {
		expectedEvictions = keys - bucketCap
	}
	maxPerBucket := h.Thresholds.MaxHeapBytesPerActiveBucket
	return newResult(
		measure("keys_processed", float64(keys), "keys", ">= 1000000", keys >= 1_000_000,
			fmt.Sprintf("%d allowed, %d rejected in %.2fs", allowed, rejected, elapsed.Seconds())),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
		measure("active_buckets", float64(active), "buckets", fmt.Sprintf("<= %d", bucketCap),
			active <= bucketCap, "LRU-bounded bucket table"),
		measure("evictions", float64(stats.Evictions), "buckets",
			fmt.Sprintf(">= %d", expectedEvictions), stats.Evictions >= uint64(expectedEvictions), ""),
		measure("heap_bytes_per_active_bucket", heapPerBucket, "bytes/bucket",
			fmt.Sprintf("<= %d", maxPerBucket), heapPerBucket <= float64(maxPerBucket),
			fmt.Sprintf("post-GC heap delta %.0f bytes over %d active buckets", float64(heapDelta), active)),
	)
}

func scenarioCardinalityAttack(h *Harness) ScenarioResult {
	const (
		syncInterval = 100 * time.Millisecond
		bucketCap    = 1_000
		kReport      = 100
		kDirective   = 50
		capacity     = 4
	)
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	rules := globalRuleYAML("cardinality", capacity, 4)
	cfg := buildGatewayConfig("gateway-cardinality", 1, syncInterval, bucketCap, kReport, rules)
	service := controllerServiceFor(clk, syncInterval, kDirective)
	client := newServiceControlClient(service)
	var lastReportSize, lastDirectiveCount int
	client.onResult = func(req *controlpb.ExchangeRequest, resp *controlpb.ExchangeResponse) {
		lastReportSize = len(req.GetReport().GetHotKeys())
		lastDirectiveCount = len(resp.GetDirectives())
	}
	inst := newSimInstance(clk, newConfigSource(cfg).Read, client, "gateway-cardinality")

	keys := h.Scale.CardinalityKeys
	if keys < 1 {
		keys = 1
	}
	req := newIPRequest("10.0.0.0", "/")
	var errorsCount int64
	for i := 0; i < keys; i++ {
		req.RemoteAddr = uniqueIPv4(i) + ":12345"
		for j := 0; j < capacity+1; j++ {
			status := serveRequest(inst.handler, inst.rec, req)
			if status != http.StatusOK && status != http.StatusTooManyRequests {
				errorsCount++
			}
		}
	}
	inst.gateway.SyncOnce(context.Background())
	stats := inst.gateway.Stats()

	return newResult(
		measure("keys_processed", float64(keys), "keys", ">= 10000", keys >= 10_000, ""),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
		measure("active_buckets", float64(stats.ActiveBuckets), "buckets", fmt.Sprintf("<= %d", bucketCap),
			stats.ActiveBuckets <= bucketCap, ""),
		measure("evictions", float64(stats.Evictions), "buckets", "> 0", stats.Evictions > 0, ""),
		measure("report_size", float64(lastReportSize), "hot keys", fmt.Sprintf("<= %d", kReport),
			lastReportSize > 0 && lastReportSize <= kReport, "K_report cap"),
		measure("directive_size", float64(lastDirectiveCount), "directives", fmt.Sprintf("<= %d", kDirective),
			lastDirectiveCount <= kDirective, "K_directive cap"),
		measure("fail_open_total", float64(stats.FailOpenTotal), "events", "= 0", stats.FailOpenTotal == 0, ""),
	)
}

func scenarioHotKeyContention(h *Harness) ScenarioResult {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	const capacity = 100
	rules := globalRuleYAML("hot-key", capacity, 1)
	cfg := buildGatewayConfig("gateway-hot", 1, 100*time.Millisecond, 0, 0, rules)
	inst := newSimInstance(clk, newConfigSource(cfg).Read, nil, "gateway-hot")

	workers := h.Scale.HotKeyWorkers
	if workers < 1 {
		workers = 1
	}
	perWorker := h.Scale.HotKeyRequestsPerWorker
	if perWorker < 1 {
		perWorker = 1
	}
	workerDurations := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	var allowed, rejected, errorsCount atomic.Int64
	startCh := make(chan struct{})
	for w := 0; w < workers; w++ {
		workerDurations[w] = make([]time.Duration, 0, perWorker)
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			req := newIPRequest("203.0.113.9", "/")
			rec := newFastRecorder()
			<-startCh
			for i := 0; i < perWorker; i++ {
				start := time.Now()
				status := serveRequest(inst.handler, rec, req)
				workerDurations[worker] = append(workerDurations[worker], time.Since(start))
				switch status {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					rejected.Add(1)
				default:
					errorsCount.Add(1)
				}
			}
		}(w)
	}
	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(start)

	total := workers * perWorker
	allDurations := make([]time.Duration, 0, total)
	for _, durations := range workerDurations {
		allDurations = append(allDurations, durations...)
	}
	p99 := p99Of(allDurations)
	stats := inst.gateway.Stats()
	return newResult(
		measure("allowed_requests", float64(allowed.Load()), "requests", fmt.Sprintf("= %d", capacity),
			allowed.Load() == capacity, "fixed clock, capacity tokens total"),
		measure("rejected_requests", float64(rejected.Load()), "requests", fmt.Sprintf("= %d", total-capacity),
			rejected.Load() == int64(total-capacity), ""),
		measure("errors", float64(errorsCount.Load()), "requests", "= 0", errorsCount.Load() == 0, ""),
		measure("p99_request_time", float64(p99)/float64(time.Millisecond), "ms", "recorded", true,
			fmt.Sprintf("%d concurrent requests on one key in %.2fms", total, float64(elapsed)/float64(time.Millisecond))),
		measure("fail_open_total", float64(stats.FailOpenTotal), "events", "= 0", stats.FailOpenTotal == 0, ""),
	)
}

func scenarioConfigReloadUnderLoad(h *Harness) ScenarioResult {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	const targetIP = "203.0.113.200"
	baseConfig := func(reload int) string {
		rules := localRuleYAML("reload-rule", 10, 0.001)
		return buildGatewayConfig("gateway-reload", 1, 100*time.Millisecond, 1_000, 0, rules) +
			fmt.Sprintf("# reload generation %d\n", reload)
	}
	source := newConfigSource(baseConfig(0))
	inst := newSimInstance(clk, source.Read, nil, "gateway-reload")

	// Drain the target key and confirm it is rejected before reloads.
	for i := 0; i < 10; i++ {
		if status := inst.requestIP(targetIP, "/"); status != http.StatusOK {
			return failResult(fmt.Errorf("drain target request %d status = %d, want 200", i+1, status))
		}
	}
	if status := inst.requestIP(targetIP, "/"); status != http.StatusTooManyRequests {
		return failResult(fmt.Errorf("target after drain status = %d, want 429", status))
	}

	requests := h.Scale.ConfigReloadRequests
	if requests < 1 {
		requests = 1
	}
	workers := h.Scale.ConfigReloadWorkers
	if workers < 1 {
		workers = 1
	}
	if workers > requests {
		workers = requests
	}
	reloads := h.Scale.Reloads
	if reloads < 1 {
		reloads = 1
	}
	perWorker := requests / workers
	remainder := requests % workers
	workerDurations := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	var allowed, rejected, errorsCount atomic.Int64
	startCh := make(chan struct{})
	for w := 0; w < workers; w++ {
		count := perWorker
		if w < remainder {
			count++
		}
		workerDurations[w] = make([]time.Duration, 0, count)
		wg.Add(1)
		go func(worker, count int) {
			defer wg.Done()
			req := newIPRequest(uniqueIPv4(200_000+worker), "/")
			rec := newFastRecorder()
			<-startCh
			for i := 0; i < count; i++ {
				start := time.Now()
				status := serveRequest(inst.handler, rec, req)
				workerDurations[worker] = append(workerDurations[worker], time.Since(start))
				switch status {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					rejected.Add(1)
				default:
					errorsCount.Add(1)
				}
			}
		}(w, count)
	}
	start := time.Now()
	close(startCh)
	for i := 1; i <= reloads; i++ {
		source.Set(baseConfig(i))
		clk.Advance(2 * time.Second)
		inst.gateway.PollIfDue()
		runtime.Gosched()
	}
	wg.Wait()
	elapsed := time.Since(start)

	targetAfterReload := inst.requestIP(targetIP, "/")
	stats := inst.gateway.Stats()
	allDurations := make([]time.Duration, 0, requests)
	for _, durations := range workerDurations {
		allDurations = append(allDurations, durations...)
	}
	p99 := p99Of(allDurations)
	latencyLimit := h.Thresholds.CheckP99Max
	expectedVersion := uint64(reloads + 1)
	return newResult(
		measure("requests_served", float64(allowed.Load()+rejected.Load()), "requests",
			fmt.Sprintf("= %d", requests), allowed.Load()+rejected.Load() == int64(requests), ""),
		measure("errors", float64(errorsCount.Load()), "requests", "= 0", errorsCount.Load() == 0, ""),
		measure("p99_latency", float64(p99)/float64(time.Millisecond), "ms",
			fmt.Sprintf("<= %.3f ms", float64(latencyLimit)/float64(time.Millisecond)), p99 <= latencyLimit,
			fmt.Sprintf("under %.2fms load while reloading", float64(elapsed)/float64(time.Millisecond))),
		measure("config_version", float64(stats.ConfigVersion), "version", fmt.Sprintf("= %d", expectedVersion),
			stats.ConfigVersion == expectedVersion, fmt.Sprintf("%d valid reloads", reloads)),
		measure("reload_failures", float64(stats.ConfigReloadFailures), "failures", "= 0",
			stats.ConfigReloadFailures == 0, ""),
		measure("drained_bucket_preserved", boolFloat(targetAfterReload == http.StatusTooManyRequests), "1/0",
			"= 1 (429 after reload)", targetAfterReload == http.StatusTooManyRequests,
			"bucket state is kept across reloads"),
		measure("fail_open_total", float64(stats.FailOpenTotal), "events", "= 0", stats.FailOpenTotal == 0, ""),
		measure("active_buckets", float64(stats.ActiveBuckets), "buckets", "> 0", stats.ActiveBuckets > 0, ""),
	)
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
