// Package m5 contains the M5 experiment instrumentation harness: deterministic
// load, fault, and experiment-validation scenarios for the assembled gateway
// and controller, with configurable pass/fail thresholds.
package m5

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// Thresholds are the configured pass/fail criteria for the M5 suite. The
// overshoot (X) and false-rejection (Y) values remain placeholders to be set
// from shadow-mode data before the controller apply gate.
type Thresholds struct {
	OvershootThresholdX           float64       `json:"overshoot_threshold_x" yaml:"overshoot_threshold_x"`
	FalseRejectionThresholdY      float64       `json:"false_rejection_threshold_y" yaml:"false_rejection_threshold_y"`
	CheckP99Max                   time.Duration `json:"check_p99_max" yaml:"check_p99_max"`
	MinSustainedRPS               float64       `json:"min_sustained_rps" yaml:"min_sustained_rps"`
	ConvergenceMaxIntervals       int           `json:"convergence_max_intervals" yaml:"convergence_max_intervals"`
	ConvergenceTolerance          float64       `json:"convergence_tolerance" yaml:"convergence_tolerance"`
	PostIdleBurstMaxMultiple      float64       `json:"post_idle_burst_max_multiple" yaml:"post_idle_burst_max_multiple"`
	BurstRuleOvershootMaxMultiple float64       `json:"burst_rule_overshoot_max_multiple" yaml:"burst_rule_overshoot_max_multiple"`
	MaxHeapBytesPerActiveBucket   uint64        `json:"max_heap_bytes_per_active_bucket" yaml:"max_heap_bytes_per_active_bucket"`
}

// DefaultThresholds returns the placeholder thresholds used by the M5 suite.
// X and Y are deliberately conservative placeholders, not tuned production
// values.
func DefaultThresholds() Thresholds {
	return Thresholds{
		OvershootThresholdX:           0.10, // placeholder X: within 10% of the limit
		FalseRejectionThresholdY:      0.05, // placeholder Y: at most 5% false rejections
		CheckP99Max:                   time.Millisecond,
		MinSustainedRPS:               5_000,
		ConvergenceMaxIntervals:       10,
		ConvergenceTolerance:          0.10,
		PostIdleBurstMaxMultiple:      4, // accepted bound: about N x capacity for N=4
		BurstRuleOvershootMaxMultiple: 4, // local burst rule: expected at most about N x limit
		MaxHeapBytesPerActiveBucket:   4_096,
	}
}

// Scale controls the workload sizes of the harness scenarios. DefaultScale is
// the full M5 workload including 1M+ unique keys.
type Scale struct {
	UniqueKeys              int `json:"unique_keys" yaml:"unique_keys"`
	CardinalityKeys         int `json:"cardinality_keys" yaml:"cardinality_keys"`
	BenchmarkIterations     int `json:"benchmark_iterations" yaml:"benchmark_iterations"`
	SustainedRequests       int `json:"sustained_requests" yaml:"sustained_requests"`
	SustainedWorkers        int `json:"sustained_workers" yaml:"sustained_workers"`
	HotKeyWorkers           int `json:"hot_key_workers" yaml:"hot_key_workers"`
	HotKeyRequestsPerWorker int `json:"hot_key_requests_per_worker" yaml:"hot_key_requests_per_worker"`
	ConfigReloadRequests    int `json:"config_reload_requests" yaml:"config_reload_requests"`
	ConfigReloadWorkers     int `json:"config_reload_workers" yaml:"config_reload_workers"`
	Reloads                 int `json:"reloads" yaml:"reloads"`
	ManyClients             int `json:"many_clients" yaml:"many_clients"`
	ExperimentWarmupTicks   int `json:"experiment_warmup_ticks" yaml:"experiment_warmup_ticks"`
	ExperimentMeasureTicks  int `json:"experiment_measure_ticks" yaml:"experiment_measure_ticks"`
}

// DefaultScale is the full M5 workload.
func DefaultScale() Scale {
	return Scale{
		UniqueKeys:              1_000_100,
		CardinalityKeys:         10_000,
		BenchmarkIterations:     50_000,
		SustainedRequests:       100_000,
		SustainedWorkers:        4,
		HotKeyWorkers:           16,
		HotKeyRequestsPerWorker: 1_000,
		ConfigReloadRequests:    20_000,
		ConfigReloadWorkers:     8,
		Reloads:                 20,
		ManyClients:             10,
		ExperimentWarmupTicks:   60,
		ExperimentMeasureTicks:  100,
	}
}

// Measurement is one observed value checked against a configured threshold.
type Measurement struct {
	Name      string  `json:"name"`
	Value     float64 `json:"value"`
	Unit      string  `json:"unit"`
	Threshold string  `json:"threshold"`
	Passed    bool    `json:"passed"`
	Note      string  `json:"note,omitempty"`
}

// ScenarioResult records one scenario's measurements and pass/fail outcome.
type ScenarioResult struct {
	Name         string        `json:"name"`
	Category     string        `json:"category"`
	Description  string        `json:"description,omitempty"`
	Passed       bool          `json:"passed"`
	Error        string        `json:"error,omitempty"`
	Measurements []Measurement `json:"measurements"`
}

// Report is the complete result of one harness run.
type Report struct {
	Thresholds Thresholds       `json:"thresholds"`
	Scale      Scale            `json:"scale"`
	Passed     bool             `json:"passed"`
	Results    []ScenarioResult `json:"results"`
}

// Harness runs the M5 scenarios with configured thresholds and workload scale.
type Harness struct {
	Thresholds Thresholds
	Scale      Scale
}

// New returns a harness with the supplied thresholds and scale.
func New(thresholds Thresholds, scale Scale) *Harness {
	return &Harness{Thresholds: thresholds, Scale: scale}
}

type scenario struct {
	name        string
	category    string
	description string
	run         func(*Harness) ScenarioResult
}

func allScenarios() []scenario {
	return []scenario{
		{name: "single_check_p99", category: "load", description: "Microbenchmark of a single gateway rate-limit check", run: scenarioSingleCheckP99},
		{name: "sustained_peak_rps", category: "load", description: "Sustained load at expected peak RPS", run: scenarioSustainedPeakRPS},
		{name: "unique_keys_1m", category: "load", description: "1M+ unique keys, memory per bucket, and eviction behavior", run: scenarioUniqueKeys1M},
		{name: "cardinality_attack", category: "load", description: "Many fake keys: bounded bucket memory and capped reports", run: scenarioCardinalityAttack},
		{name: "hot_key_contention", category: "load", description: "Concurrent requests on one hot key", run: scenarioHotKeyContention},
		{name: "config_reload_under_load", category: "load", description: "Config reloads while requests are in flight", run: scenarioConfigReloadUnderLoad},
		{name: "skewed_load_balancer", category: "experiment", description: "Legitimate traffic at 80% of limit behind a 70/10/10/10 load balancer", run: scenarioSkewedLoadBalancer},
		{name: "n_instance_overshoot", category: "experiment", description: "One client at 3x the sustained limit spread across N instances", run: scenarioNInstanceOvershoot},
		{name: "many_clients_one_limit", category: "experiment", description: "Many keys between 50% and 150% of the shared limit", run: scenarioManyClientsOneLimit},
		{name: "burst_rule_overshoot", category: "experiment", description: "Local burst rule overshoot across N instances", run: scenarioBurstRuleOvershoot},
		{name: "post_idle_global_burst", category: "experiment", description: "Post-idle global burst across N instances", run: scenarioPostIdleGlobalBurst},
		{name: "convergence", category: "experiment", description: "Step change in demand on one key", run: scenarioConvergence},
		{name: "controller_outage", category: "experiment", description: "Controller killed under load", run: scenarioControllerOutage},
	}
}

// RunAll runs every scenario in order and returns the recorded report.
func (h *Harness) RunAll(ctx context.Context) Report {
	report := Report{Thresholds: h.Thresholds, Scale: h.Scale, Passed: true}
	for _, sc := range allScenarios() {
		result := h.runScenario(ctx, sc)
		if !result.Passed {
			report.Passed = false
		}
		report.Results = append(report.Results, result)
	}
	return report
}

// RunNamed runs one scenario by name.
func (h *Harness) RunNamed(ctx context.Context, name string) (ScenarioResult, bool) {
	for _, sc := range allScenarios() {
		if sc.name == name {
			return h.runScenario(ctx, sc), true
		}
	}
	return ScenarioResult{}, false
}

func (h *Harness) runScenario(ctx context.Context, sc scenario) ScenarioResult {
	result := ScenarioResult{Name: sc.name, Category: sc.category, Description: sc.description}
	if err := ctx.Err(); err != nil {
		result.Error = err.Error()
		return result
	}
	if sc.run == nil {
		result.Error = "scenario has no implementation"
		return result
	}
	result = sc.run(h)
	result.Name = sc.name
	result.Category = sc.category
	result.Description = sc.description
	result.Passed = result.Error == "" && len(result.Measurements) > 0
	for _, m := range result.Measurements {
		if !m.Passed {
			result.Passed = false
		}
	}
	return result
}

func newResult(measurements ...Measurement) ScenarioResult {
	return ScenarioResult{Measurements: measurements}
}

func failResult(err error) ScenarioResult {
	return ScenarioResult{Error: err.Error()}
}

func measure(name string, value float64, unit, threshold string, passed bool, note string) Measurement {
	return Measurement{Name: name, Value: value, Unit: unit, Threshold: threshold, Passed: passed, Note: note}
}

func pct(v float64) string {
	return fmt.Sprintf("%.2f%%", v*100)
}

func p99Of(durations []time.Duration) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * 0.99)
	return sorted[idx]
}

// WriteJSON writes the report as indented JSON.
func (r Report) WriteJSON(path string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if path == "" || path == "-" {
		_, err = os.Stdout.Write(data)
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// Markdown renders the report as a human-readable results document.
func (r Report) Markdown() string {
	var b strings.Builder
	b.WriteString("# M5 load, fault, and experiment validation results\n\n")
	b.WriteString("Generated by `cmd/m5` against the assembled gateway and controller in-process. ")
	b.WriteString("The overshoot threshold X and false-rejection threshold Y are placeholders to set from shadow-mode data. ")
	b.WriteString("The accepted post-idle global burst bound is about N x capacity (see ADR 0001); the scenario below records the observed burst and how many capacity multiples it represents.\n\n")
	b.WriteString("## Configured thresholds\n\n")
	b.WriteString("| Threshold | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Overshoot tolerance X | %s |\n", pct(r.Thresholds.OvershootThresholdX))
	fmt.Fprintf(&b, "| False-rejection threshold Y | %s |\n", pct(r.Thresholds.FalseRejectionThresholdY))
	fmt.Fprintf(&b, "| Check p99 target | %s |\n", r.Thresholds.CheckP99Max)
	fmt.Fprintf(&b, "| Minimum sustained RPS | %.0f |\n", r.Thresholds.MinSustainedRPS)
	fmt.Fprintf(&b, "| Convergence maximum intervals | %d |\n", r.Thresholds.ConvergenceMaxIntervals)
	fmt.Fprintf(&b, "| Convergence share tolerance | %.2f |\n", r.Thresholds.ConvergenceTolerance)
	fmt.Fprintf(&b, "| Post-idle burst bound | %.1f x capacity |\n", r.Thresholds.PostIdleBurstMaxMultiple)
	fmt.Fprintf(&b, "| Burst-rule overshoot bound | %.1f x limit |\n", r.Thresholds.BurstRuleOvershootMaxMultiple)
	fmt.Fprintf(&b, "| Max heap bytes per active bucket | %d |\n\n", r.Thresholds.MaxHeapBytesPerActiveBucket)
	b.WriteString("## Summary\n\n")
	b.WriteString("| Scenario | Category | Status | Key observations |\n|---|---|---|---|\n")
	for _, result := range r.Results {
		status := "PASS"
		if !result.Passed {
			status = "FAIL"
		}
		obs := summarize(result)
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", result.Name, result.Category, status, obs)
	}
	b.WriteString("\n## Scenario details\n")
	for _, result := range r.Results {
		status := "PASS"
		if !result.Passed {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "\n### `%s` — %s\n\n", result.Name, status)
		if result.Description != "" {
			b.WriteString(result.Description + "\n\n")
		}
		if result.Error != "" {
			b.WriteString("Error: " + result.Error + "\n\n")
		}
		if len(result.Measurements) > 0 {
			b.WriteString("| Measurement | Observed | Threshold | Result | Note |\n|---|---|---|---|---|\n")
			for _, m := range result.Measurements {
				check := "PASS"
				if !m.Passed {
					check = "FAIL"
				}
				fmt.Fprintf(&b, "| %s | %s %s | %s | %s | %s |\n",
					m.Name, formatValue(m.Value), m.Unit, m.Threshold, check, m.Note)
			}
		}
	}
	return b.String()
}

func summarize(result ScenarioResult) string {
	var parts []string
	for _, m := range result.Measurements {
		parts = append(parts, fmt.Sprintf("%s=%s %s", m.Name, formatValue(m.Value), m.Unit))
	}
	if result.Error != "" {
		parts = append(parts, "error="+result.Error)
	}
	return strings.Join(parts, "; ")
}

func formatValue(value float64) string {
	if value == float64(int64(value)) && value < 1e15 && value > -1e15 {
		return fmt.Sprintf("%.0f", value)
	}
	return fmt.Sprintf("%.4g", value)
}

// WriteMarkdown writes the report as Markdown.
func (r Report) WriteMarkdown(path string) error {
	content := r.Markdown()
	if path == "" || path == "-" {
		_, err := os.Stdout.WriteString(content)
		return err
	}
	return os.WriteFile(path, []byte(content), 0o644)
}

// Bytes renders the JSON report into a buffer, useful for tests and callers.
func (r Report) Bytes() []byte {
	var buf bytes.Buffer
	_ = json.NewEncoder(&buf).Encode(r)
	return buf.Bytes()
}
