package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/MikelGV/Rate-Limit/internal/m5"
)

func main() {
	thresholds := m5.DefaultThresholds()
	scale := m5.DefaultScale()

	scenario := flag.String("scenario", "", "run a single scenario by name (default: all)")
	jsonPath := flag.String("json", "", "write the JSON report to this path ('-' for stdout)")
	markdownPath := flag.String("markdown", "-", "write the Markdown report to this path ('-' for stdout, empty to skip)")

	flag.Float64Var(&thresholds.OvershootThresholdX, "x", thresholds.OvershootThresholdX, "overshoot tolerance X as a ratio (placeholder from shadow-mode data)")
	flag.Float64Var(&thresholds.FalseRejectionThresholdY, "y", thresholds.FalseRejectionThresholdY, "false-rejection threshold Y as a ratio (placeholder from shadow-mode data)")
	flag.DurationVar(&thresholds.CheckP99Max, "p99", thresholds.CheckP99Max, "maximum added check p99 latency")
	flag.Float64Var(&thresholds.MinSustainedRPS, "min-rps", thresholds.MinSustainedRPS, "minimum sustained throughput in requests/second")
	flag.IntVar(&thresholds.ConvergenceMaxIntervals, "convergence-intervals", thresholds.ConvergenceMaxIntervals, "maximum sync intervals for share convergence")
	flag.Float64Var(&thresholds.ConvergenceTolerance, "convergence-tolerance", thresholds.ConvergenceTolerance, "maximum absolute share error for convergence")
	flag.Float64Var(&thresholds.PostIdleBurstMaxMultiple, "post-idle-max", thresholds.PostIdleBurstMaxMultiple, "maximum accepted post-idle burst in multiples of capacity")
	flag.Float64Var(&thresholds.BurstRuleOvershootMaxMultiple, "burst-max", thresholds.BurstRuleOvershootMaxMultiple, "maximum accepted local burst-rule overshoot multiple")
	flag.Uint64Var(&thresholds.MaxHeapBytesPerActiveBucket, "max-heap-per-bucket", thresholds.MaxHeapBytesPerActiveBucket, "maximum retained heap bytes per active bucket")

	flag.IntVar(&scale.UniqueKeys, "unique-keys", scale.UniqueKeys, "unique keys for the 1M+ unique-keys scenario")
	flag.IntVar(&scale.CardinalityKeys, "cardinality-keys", scale.CardinalityKeys, "unique keys for the cardinality-attack scenario")
	flag.IntVar(&scale.BenchmarkIterations, "benchmark-iterations", scale.BenchmarkIterations, "iterations for the single-check benchmark")
	flag.IntVar(&scale.SustainedRequests, "sustained-requests", scale.SustainedRequests, "requests for the sustained peak RPS scenario")
	flag.IntVar(&scale.SustainedWorkers, "sustained-workers", scale.SustainedWorkers, "workers for the sustained peak RPS scenario")
	flag.IntVar(&scale.HotKeyWorkers, "hot-key-workers", scale.HotKeyWorkers, "workers for the hot-key contention scenario")
	flag.IntVar(&scale.HotKeyRequestsPerWorker, "hot-key-requests", scale.HotKeyRequestsPerWorker, "requests per worker for the hot-key contention scenario")
	flag.IntVar(&scale.ConfigReloadRequests, "config-reload-requests", scale.ConfigReloadRequests, "requests for config reload under load")
	flag.IntVar(&scale.ConfigReloadWorkers, "config-reload-workers", scale.ConfigReloadWorkers, "workers for config reload under load")
	flag.IntVar(&scale.Reloads, "reloads", scale.Reloads, "config reloads under load")
	flag.IntVar(&scale.ManyClients, "many-clients", scale.ManyClients, "keys for the many-clients-one-limit scenario")
	flag.IntVar(&scale.ExperimentWarmupTicks, "experiment-warmup-ticks", scale.ExperimentWarmupTicks, "warmup ticks for experiment scenarios")
	flag.IntVar(&scale.ExperimentMeasureTicks, "experiment-measure-ticks", scale.ExperimentMeasureTicks, "measurement ticks for experiment scenarios")

	flag.Parse()

	harness := m5.New(thresholds, scale)
	ctx := context.Background()
	var report m5.Report
	if *scenario != "" {
		result, ok := harness.RunNamed(ctx, *scenario)
		if !ok {
			fmt.Fprintf(os.Stderr, "unknown scenario %q\n", *scenario)
			os.Exit(2)
		}
		report = m5.Report{Thresholds: thresholds, Scale: scale, Passed: result.Passed, Results: []m5.ScenarioResult{result}}
	} else {
		report = harness.RunAll(ctx)
	}

	if *jsonPath != "" {
		if err := report.WriteJSON(*jsonPath); err != nil {
			fmt.Fprintf(os.Stderr, "write JSON report: %v\n", err)
			os.Exit(2)
		}
	}
	if *markdownPath != "" {
		if err := report.WriteMarkdown(*markdownPath); err != nil {
			fmt.Fprintf(os.Stderr, "write Markdown report: %v\n", err)
			os.Exit(2)
		}
	}
	if !report.Passed {
		fmt.Fprintln(os.Stderr, "M5 validation failed")
		os.Exit(1)
	}
}
