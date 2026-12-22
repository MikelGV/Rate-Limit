package m5

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
)

const experimentSyncInterval = 100 * time.Millisecond

func sendToInstance(inst *simInstance, ip string, count int) (allowed, rejected, errorsCount int) {
	for i := 0; i < count; i++ {
		switch inst.requestIP(ip, "/") {
		case http.StatusOK:
			allowed++
		case http.StatusTooManyRequests:
			rejected++
		default:
			errorsCount++
		}
	}
	return allowed, rejected, errorsCount
}

func shareRecorder(identityKey, ruleID string) (func(*controlpb.ExchangeRequest, *controlpb.ExchangeResponse), func(string) (float64, bool)) {
	token := keytoken.Derive([]byte("m5-cluster-secret"), identityKey)
	var mu sync.Mutex
	shares := make(map[string]float64)
	record := func(req *controlpb.ExchangeRequest, resp *controlpb.ExchangeResponse) {
		for _, directive := range resp.GetDirectives() {
			if directive.GetRuleId() != ruleID || directive.GetKeyToken() != token {
				continue
			}
			mu.Lock()
			shares[req.GetInstanceId()] = directive.GetShare()
			mu.Unlock()
		}
	}
	get := func(instanceID string) (float64, bool) {
		mu.Lock()
		defer mu.Unlock()
		share, ok := shares[instanceID]
		return share, ok
	}
	return record, get
}

func scenarioSkewedLoadBalancer(h *Harness) ScenarioResult {
	const (
		n              = 4
		refillRate     = 125.0
		capacity       = 125
		identityIP     = "203.0.113.50"
		ruleID         = "sustained"
		settleMaxTicks = 200
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate), "hot_key_threshold: 1.0")
	if err != nil {
		return failResult(err)
	}
	record, shareOf := shareRecorder("ip:"+identityIP, ruleID)
	cluster.client.onResult = record

	// Combined legitimate demand is 80% of the limit (100 req/s). The skewed
	// load balancer sends 70/10/10/10 across the four instances: per 100ms
	// tick that is 10 requests, split exactly 7/1/1/1.
	weights := []int{7, 1, 1, 1}
	targetShares := []float64{0.7, 0.1, 0.1, 0.1}

	converged := false
	var warmupTicks int
	for tick := 0; tick < settleMaxTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := range cluster.instances {
			_, _, errs := sendToInstance(cluster.instances[i], identityIP, weights[i])
			if errs != 0 {
				return failResult(fmt.Errorf("warmup tick %d instance %d had %d HTTP errors", tick, i, errs))
			}
		}
		cluster.syncAll()
		warmupTicks = tick + 1
		if allSharesNear(cluster, shareOf, targetShares, 0.02) {
			converged = true
			break
		}
	}
	if !converged {
		return failResult(fmt.Errorf("controller shares did not converge to skewed targets within %d ticks", settleMaxTicks))
	}

	measureTicks := h.Scale.ExperimentMeasureTicks
	if measureTicks < 1 {
		measureTicks = 1
	}
	// A legitimate key stays hot for the measurement window (short enough
	// that its refilling bucket does not cool off), so we measure 2s by
	// default rather than the long full-experiment window.
	if measureTicks > 20 {
		measureTicks = 20
	}
	var attempts, rejected, errorsCount int
	for tick := 0; tick < measureTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := range cluster.instances {
			_, rej, errs := sendToInstance(cluster.instances[i], identityIP, weights[i])
			attempts += weights[i]
			rejected += rej
			errorsCount += errs
		}
		cluster.syncAll()
	}
	rate := float64(rejected) / float64(attempts)
	y := h.Thresholds.FalseRejectionThresholdY
	return newResult(
		measure("false_rejection_rate", rate, "ratio", fmt.Sprintf("<= %s", pct(y)), rate <= y,
			fmt.Sprintf("%d rejected of %d legitimate requests", rejected, attempts)),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
		measure("warmup_sync_intervals", float64(warmupTicks), "intervals", "recorded", true,
			"intervals until 70/10/10/10 shares were within 0.02 of target"),
		measure("measurement_sync_intervals", float64(measureTicks), "intervals", "recorded", true,
			"legitimate traffic at 80% of the limit"),
	)
}

func allSharesNear(cluster *experimentCluster, shareOf func(string) (float64, bool), targets []float64, tolerance float64) bool {
	for i, inst := range cluster.instances {
		share, ok := shareOf(inst.id)
		if !ok || math.Abs(share-targets[i]) > tolerance {
			return false
		}
	}
	return true
}

func scenarioNInstanceOvershoot(h *Harness) ScenarioResult {
	const (
		n          = 4
		refillRate = 160.0
		capacity   = 160
		identityIP = "203.0.113.51"
		ruleID     = "sustained"
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate))
	if err != nil {
		return failResult(err)
	}

	// One client at 3x the sustained limit spread evenly across N instances:
	// 480 req/s total = 48 per 100ms tick = 12 per instance.
	const perInstancePerTick = 12
	warmupTicks := h.Scale.ExperimentWarmupTicks
	if warmupTicks < 60 {
		warmupTicks = 60
	}
	var errorsCount int
	for tick := 0; tick < warmupTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := 0; i < n; i++ {
			_, _, errs := sendToInstance(cluster.instances[i], identityIP, perInstancePerTick)
			errorsCount += errs
		}
		cluster.syncAll()
	}
	// Wait three sync intervals after warmup, then measure the admitted rate.
	for tick := 0; tick < 3; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := 0; i < n; i++ {
			_, _, errs := sendToInstance(cluster.instances[i], identityIP, perInstancePerTick)
			errorsCount += errs
		}
		cluster.syncAll()
	}

	measureTicks := h.Scale.ExperimentMeasureTicks
	if measureTicks < 1 {
		measureTicks = 1
	}
	var allowed int
	for tick := 0; tick < measureTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := 0; i < n; i++ {
			ok, _, errs := sendToInstance(cluster.instances[i], identityIP, perInstancePerTick)
			allowed += ok
			errorsCount += errs
		}
		cluster.syncAll()
	}
	elapsedSeconds := float64(measureTicks) * experimentSyncInterval.Seconds()
	admittedRate := float64(allowed) / elapsedSeconds
	ratio := admittedRate / refillRate
	x := h.Thresholds.OvershootThresholdX
	deviation := math.Abs(ratio - 1)
	histogramExposed := strings.Contains(cluster.instances[0].gateway.Metrics(), "ratelimit_global_overshoot_ratio_count")
	return newResult(
		measure("admitted_rate", admittedRate, "req/s", fmt.Sprintf("within %s of %.0f req/s", pct(x), refillRate),
			deviation <= x, fmt.Sprintf("observed ratio %.4f", ratio)),
		measure("overshoot_ratio", ratio, "ratio", fmt.Sprintf("within %.2f of 1.0", 1+x),
			deviation <= x, "measured after 3 sync intervals"),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
		measure("global_overshoot_histogram", boolFloat(histogramExposed), "1/0", "= 1",
			histogramExposed, "ratelimit_global_overshoot_ratio exposed"),
	)
}

func scenarioManyClientsOneLimit(h *Harness) ScenarioResult {
	const (
		n          = 4
		refillRate = 160.0
		capacity   = 160
		ruleID     = "sustained"
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate))
	if err != nil {
		return failResult(err)
	}
	clients := h.Scale.ManyClients
	if clients < 1 {
		clients = 1
	}
	fractionPattern := []float64{0.5, 0.75, 1.0, 1.25, 1.5}
	// Warmup long enough to drain over-limit buckets on every instance, which
	// at the default 1/N share can take up to ~160 sync intervals.
	const warmupTicks = 250
	measureTicks := h.Scale.ExperimentMeasureTicks
	if measureTicks < 1 {
		measureTicks = 1
	}

	perTickForFraction := func(fraction float64) int {
		perInstance := int(math.Round(fraction * refillRate * experimentSyncInterval.Seconds() / float64(n)))
		if perInstance < 1 {
			perInstance = 1
		}
		return perInstance
	}
	ips := make([]string, clients)
	fractions := make([]float64, clients)
	perInstanceCounts := make([]int, clients)
	for c := 0; c < clients; c++ {
		ips[c] = uniqueIPv4(300_000 + c)
		fractions[c] = fractionPattern[c%len(fractionPattern)]
		perInstanceCounts[c] = perTickForFraction(fractions[c])
	}

	var errorsCount int
	for tick := 0; tick < warmupTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for c := 0; c < clients; c++ {
			for i := 0; i < n; i++ {
				_, _, errs := sendToInstance(cluster.instances[i], ips[c], perInstanceCounts[c])
				errorsCount += errs
			}
		}
		cluster.syncAll()
	}

	allowed := make([]int, clients)
	attempts := make([]int, clients)
	for tick := 0; tick < measureTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for c := 0; c < clients; c++ {
			for i := 0; i < n; i++ {
				ok, _, errs := sendToInstance(cluster.instances[i], ips[c], perInstanceCounts[c])
				allowed[c] += ok
				attempts[c] += perInstanceCounts[c]
				errorsCount += errs
			}
		}
		cluster.syncAll()
	}

	elapsedSeconds := float64(measureTicks) * experimentSyncInterval.Seconds()
	maxOvershootDeviation := 0.0
	maxOverRatio := 0.0
	maxUnderFalseRejection := 0.0
	x := h.Thresholds.OvershootThresholdX
	y := h.Thresholds.FalseRejectionThresholdY
	for c := 0; c < clients; c++ {
		admittedRate := float64(allowed[c]) / elapsedSeconds
		if fractions[c] <= 1.0 {
			falseRejection := float64(attempts[c]-allowed[c]) / float64(attempts[c])
			if falseRejection > maxUnderFalseRejection {
				maxUnderFalseRejection = falseRejection
			}
			continue
		}
		ratio := admittedRate / refillRate
		if ratio > maxOverRatio {
			maxOverRatio = ratio
		}
		if deviation := math.Abs(ratio - 1); deviation > maxOvershootDeviation {
			maxOvershootDeviation = deviation
		}
	}
	return newResult(
		measure("max_over_limit_ratio", maxOverRatio, "ratio", fmt.Sprintf("within %s of 1.0", pct(x)),
			maxOvershootDeviation <= x, "per-key admitted rate vs limit for keys above the limit"),
		measure("under_limit_false_rejection_rate", maxUnderFalseRejection, "ratio", fmt.Sprintf("<= %s", pct(y)),
			maxUnderFalseRejection <= y, "per-key false rejection max for keys at or below the limit"),
		measure("clients", float64(clients), "keys", "recorded", true,
			"demand between 50% and 150% of each key's limit"),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
	)
}

func scenarioBurstRuleOvershoot(h *Harness) ScenarioResult {
	const (
		n          = 4
		refillRate = 10.0
		capacity   = 10
		identityIP = "203.0.113.52"
	)
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	rules := localRuleYAML("burst-local", capacity, refillRate)
	instances := make([]*simInstance, n)
	for i := 0; i < n; i++ {
		cfg := buildGatewayConfig(fmt.Sprintf("gateway-burst-%d", i), n, experimentSyncInterval, 0, 0, rules)
		instances[i] = newSimInstance(clk, newConfigSource(cfg).Read, nil, fmt.Sprintf("gateway-burst-%d", i))
	}
	const perInstancePerTick = 3
	warmupTicks := h.Scale.ExperimentWarmupTicks
	if warmupTicks < 20 {
		warmupTicks = 20
	}
	var errorsCount int
	for tick := 0; tick < warmupTicks; tick++ {
		clk.Advance(experimentSyncInterval)
		for _, inst := range instances {
			_, _, errs := sendToInstance(inst, identityIP, perInstancePerTick)
			errorsCount += errs
		}
	}
	measureTicks := h.Scale.ExperimentMeasureTicks
	if measureTicks < 1 {
		measureTicks = 1
	}
	var allowed int
	for tick := 0; tick < measureTicks; tick++ {
		clk.Advance(experimentSyncInterval)
		for _, inst := range instances {
			ok, _, errs := sendToInstance(inst, identityIP, perInstancePerTick)
			allowed += ok
			errorsCount += errs
		}
	}
	elapsedSeconds := float64(measureTicks) * experimentSyncInterval.Seconds()
	admittedRate := float64(allowed) / elapsedSeconds
	ratio := admittedRate / refillRate
	maxMultiple := h.Thresholds.BurstRuleOvershootMaxMultiple
	return newResult(
		measure("burst_rule_overshoot_ratio", ratio, "ratio", fmt.Sprintf("<= %.2f x limit", maxMultiple),
			ratio <= maxMultiple+1e-9,
			fmt.Sprintf("local burst rule across %d instances: %.1f req/s vs %.1f req/s configured", n, admittedRate, refillRate)),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
	)
}

func scenarioPostIdleGlobalBurst(h *Harness) ScenarioResult {
	const (
		n          = 4
		refillRate = 10.0
		capacity   = 20
		identityIP = "203.0.113.53"
		ruleID     = "sustained"
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate))
	if err != nil {
		return failResult(err)
	}
	// Consume a few tokens on each instance, then stay idle long enough for
	// every bucket to refill to its full (undivided) capacity.
	for i := 0; i < n; i++ {
		if _, _, errs := sendToInstance(cluster.instances[i], identityIP, 5); errs != 0 {
			return failResult(fmt.Errorf("pre-idle consume on instance %d had %d errors", i, errs))
		}
	}
	cluster.clock.Advance(5 * time.Second)

	burstPerInstance := 2 * capacity
	var allowed, rejected, errorsCount int
	for i := 0; i < n; i++ {
		ok, rej, errs := sendToInstance(cluster.instances[i], identityIP, burstPerInstance)
		allowed += ok
		rejected += rej
		errorsCount += errs
	}
	multiple := float64(allowed) / float64(capacity)
	maxMultiple := h.Thresholds.PostIdleBurstMaxMultiple
	return newResult(
		measure("post_idle_burst_tokens", float64(allowed), "tokens", fmt.Sprintf("<= %.1f x capacity (%d)", maxMultiple, int(maxMultiple)*capacity),
			multiple <= maxMultiple+1e-9,
			fmt.Sprintf("accepted bound is about N x capacity = %d x %d = %d tokens", n, capacity, n*capacity)),
		measure("post_idle_burst_capacity_multiple", multiple, "capacity multiples", fmt.Sprintf("<= %.1f", maxMultiple),
			multiple <= maxMultiple+1e-9,
			fmt.Sprintf("%d instances each refilled to capacity %d before the burst", n, capacity)),
		measure("rejected_burst_requests", float64(rejected), "requests", "recorded", true, ""),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
	)
}

func scenarioConvergence(h *Harness) ScenarioResult {
	const (
		n          = 2
		refillRate = 20.0
		capacity   = 20
		identityIP = "203.0.113.60"
		ruleID     = "sustained"
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate))
	if err != nil {
		return failResult(err)
	}
	record, shareOf := shareRecorder("ip:"+identityIP, ruleID)
	cluster.client.onResult = record

	// Both instances remain hot: demand is 10x the limit with a 90/10 split.
	// Before the step A gets 18 requests/tick, B gets 2; after the step A gets
	// 2 and B gets 18, so the target shares move from 0.9/0.1 to 0.1/0.9.
	var errorsCount int
	runTick := func(aCount, bCount int) {
		cluster.clock.Advance(experimentSyncInterval)
		_, _, errs := sendToInstance(cluster.instances[0], identityIP, aCount)
		errorsCount += errs
		_, _, errs = sendToInstance(cluster.instances[1], identityIP, bCount)
		errorsCount += errs
		cluster.syncAll()
	}

	convergedWarmup := false
	for tick := 0; tick < 80; tick++ {
		runTick(18, 2)
		shareA, okA := shareOf(cluster.instances[0].id)
		shareB, okB := shareOf(cluster.instances[1].id)
		if okA && okB && math.Abs(shareA-0.9) <= 0.02 && math.Abs(shareB-0.1) <= 0.02 {
			convergedWarmup = true
			break
		}
	}
	if !convergedWarmup {
		return failResult(fmt.Errorf("shares did not reach the pre-step 0.9/0.1 targets"))
	}

	tolerance := h.Thresholds.ConvergenceTolerance
	maxIntervals := h.Thresholds.ConvergenceMaxIntervals
	if maxIntervals < 1 {
		maxIntervals = 1
	}
	maxSearch := maxIntervals * 10
	if maxSearch < 100 {
		maxSearch = 100
	}
	intervals := 0
	maxError := 1.0
	converged := false
	for tick := 1; tick <= maxSearch; tick++ {
		runTick(2, 18)
		shareA, okA := shareOf(cluster.instances[0].id)
		shareB, okB := shareOf(cluster.instances[1].id)
		if !okA || !okB {
			continue
		}
		errA := math.Abs(shareA - 0.1)
		errB := math.Abs(shareB - 0.9)
		maxError = math.Max(errA, errB)
		if maxError <= tolerance {
			intervals = tick
			converged = true
			break
		}
	}
	if !converged {
		return failResult(fmt.Errorf("shares did not converge within %d intervals (tolerance %.2f)", maxSearch, tolerance))
	}
	return newResult(
		measure("intervals_to_converge", float64(intervals), "sync intervals",
			fmt.Sprintf("<= %d", maxIntervals), intervals <= maxIntervals,
			fmt.Sprintf("step change from 0.9/0.1 to 0.1/0.9 within %.2f share tolerance", tolerance)),
		measure("final_share_error", maxError, "ratio", fmt.Sprintf("<= %.2f", tolerance),
			maxError <= tolerance, ""),
		measure("errors", float64(errorsCount), "requests", "= 0", errorsCount == 0, ""),
	)
}

func scenarioControllerOutage(h *Harness) ScenarioResult {
	const (
		n          = 4
		refillRate = 160.0
		capacity   = 160
		identityIP = "203.0.113.70"
		ruleID     = "sustained"
	)
	cluster, err := newExperimentCluster(n, experimentSyncInterval, 0, 0, 0, globalRuleYAML(ruleID, capacity, refillRate))
	if err != nil {
		return failResult(err)
	}
	// All traffic for the key is concentrated on instance 0, so the controller
	// assigns it a large share (about 0.925) while other instances are live.
	const demandPerTick = 24 // 1.5x the sustained limit of 160 req/s
	warmupTicks := h.Scale.ExperimentWarmupTicks
	if warmupTicks < 40 {
		warmupTicks = 40
	}
	var errorsCount int
	for tick := 0; tick < warmupTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		_, _, errs := sendToInstance(cluster.instances[0], identityIP, demandPerTick)
		errorsCount += errs
		cluster.syncAll()
	}
	if cluster.instances[0].gateway.Stats().ActiveDirectives == 0 {
		return failResult(fmt.Errorf("no directives were active before the outage"))
	}

	// Controller outage: availability and latency must be unaffected.
	cluster.client.SetOutage(true)
	var outageDurations []time.Duration
	var outageAllowed, outageRejected int
	headerPresent := false
	const outageTicks = 15 // 1.5s: past the 3-interval TTL and 10-interval stale alert
	const measureFromTick = 5
	var measuredAllowed, measuredAttempts int
	for tick := 0; tick < outageTicks; tick++ {
		cluster.clock.Advance(experimentSyncInterval)
		for i := 0; i < demandPerTick; i++ {
			start := time.Now()
			status := cluster.instances[0].requestIP(identityIP, "/")
			outageDurations = append(outageDurations, time.Since(start))
			switch status {
			case http.StatusOK:
				outageAllowed++
				if tick >= measureFromTick {
					measuredAllowed++
				}
			case http.StatusTooManyRequests:
				outageRejected++
			default:
				errorsCount++
			}
			if tick >= measureFromTick {
				measuredAttempts++
			}
		}
		if tick == measureFromTick && cluster.instances[0].rec.header.Get("RateLimit-Limit") == "" {
			headerPresent = false
		} else if tick == measureFromTick {
			headerPresent = true
		}
		for _, inst := range cluster.instances {
			inst.gateway.SyncOnce(context.Background())
		}
	}
	stats := cluster.instances[0].gateway.Stats()
	metrics := cluster.instances[0].gateway.Metrics()
	staleMetric := strings.Contains(metrics, "ratelimit_directives_stale 1")
	p99 := p99Of(outageDurations)
	latencyLimit := h.Thresholds.CheckP99Max

	measureSeconds := float64(outageTicks-measureFromTick) * experimentSyncInterval.Seconds()
	admittedRate := float64(measuredAllowed) / measureSeconds
	defaultShareBound := refillRate / float64(n)
	ratioToBound := admittedRate / defaultShareBound
	return newResult(
		measure("availability_errors", float64(errorsCount), "requests", "= 0", errorsCount == 0,
			fmt.Sprintf("%d allowed, %d rejected with 429 during outage", outageAllowed, outageRejected)),
		measure("outage_p99_latency", float64(p99)/float64(time.Millisecond), "ms",
			fmt.Sprintf("<= %.3f ms", float64(latencyLimit)/float64(time.Millisecond)), p99 <= latencyLimit, ""),
		measure("fail_open_total", float64(stats.FailOpenTotal), "events", "= 0", stats.FailOpenTotal == 0, ""),
		measure("headers_intact", boolFloat(headerPresent), "1/0", "= 1", headerPresent,
			"rate-limit headers still emitted under outage"),
		measure("active_directives_after_ttl", float64(stats.ActiveDirectives), "directives", "= 0",
			stats.ActiveDirectives == 0, "fallback to default share 1/N"),
		measure("directives_stale_alert", boolFloat(stats.DirectivesStale && staleMetric), "1/0", "= 1",
			stats.DirectivesStale && staleMetric, "stale-directive metric fires past 10 sync intervals"),
		measure("degraded_admitted_rate", admittedRate, "req/s",
			fmt.Sprintf("<= %.0f req/s (limit/N)", defaultShareBound), ratioToBound <= 1.05,
			fmt.Sprintf("%.2fx of default-share bound %.0f req/s (limit %.0f req/s)", ratioToBound, defaultShareBound, refillRate)),
	)
}
