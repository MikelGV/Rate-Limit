package m5

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestExperimentScenariosPassWithPlaceholderThresholds(t *testing.T) {
	h := New(DefaultThresholds(), DefaultScale())
	for _, name := range []string{
		"skewed_load_balancer",
		"n_instance_overshoot",
		"many_clients_one_limit",
		"burst_rule_overshoot",
		"post_idle_global_burst",
		"convergence",
		"controller_outage",
	} {
		t.Run(name, func(t *testing.T) {
			result, ok := h.RunNamed(context.Background(), name)
			if !ok {
				t.Fatalf("scenario %q not found", name)
			}
			if !result.Passed {
				t.Fatalf("scenario failed: error=%q measurements=%+v", result.Error, result.Measurements)
			}
		})
	}
}

func TestLoadScenariosProduceMemoryAndEvictionEvidence(t *testing.T) {
	h := New(DefaultThresholds(), DefaultScale())
	if testing.Short() {
		t.Skip("skipping 1M unique-key load scenario in short mode")
	}
	for _, name := range []string{
		"cardinality_attack",
		"hot_key_contention",
		"config_reload_under_load",
		"unique_keys_1m",
	} {
		t.Run(name, func(t *testing.T) {
			result, ok := h.RunNamed(context.Background(), name)
			if !ok {
				t.Fatalf("scenario %q not found", name)
			}
			if !result.Passed {
				t.Fatalf("scenario failed: error=%q measurements=%+v", result.Error, result.Measurements)
			}
			if name == "unique_keys_1m" || name == "cardinality_attack" {
				var evictions, active float64
				for _, m := range result.Measurements {
					switch m.Name {
					case "evictions":
						evictions = m.Value
					case "active_buckets":
						active = m.Value
					}
				}
				if evictions <= 0 || active <= 0 {
					t.Fatalf("memory/eviction evidence missing: %+v", result.Measurements)
				}
			}
		})
	}
}

func TestSingleCheckAndSustainedLoadScenarios(t *testing.T) {
	thresholds := DefaultThresholds()
	scale := DefaultScale()
	scale.BenchmarkIterations = 5_000
	scale.SustainedRequests = 10_000
	scale.SustainedWorkers = 1
	// Timing thresholds are exercised by cmd/m5; keep the unit test focused on
	// the scenario plumbing and recorded measurements.
	thresholds.MinSustainedRPS = 100
	thresholds.CheckP99Max = time.Second
	h := New(thresholds, scale)
	for _, name := range []string{"single_check_p99", "sustained_peak_rps"} {
		result, ok := h.RunNamed(context.Background(), name)
		if !ok {
			t.Fatalf("scenario %q not found", name)
		}
		if !result.Passed {
			t.Fatalf("scenario %q failed: error=%q measurements=%+v", name, result.Error, result.Measurements)
		}
		if len(result.Measurements) == 0 {
			t.Fatalf("scenario %q recorded no measurements", name)
		}
	}
}

func TestHarnessRecordsPassFailAgainstConfiguredThresholds(t *testing.T) {
	thresholds := DefaultThresholds()
	h := New(thresholds, DefaultScale())
	passing, ok := h.RunNamed(context.Background(), "post_idle_global_burst")
	if !ok || !passing.Passed {
		t.Fatalf("default thresholds should pass: ok=%v result=%+v", ok, passing)
	}

	thresholds.PostIdleBurstMaxMultiple = 1
	strict := New(thresholds, DefaultScale())
	failing, ok := strict.RunNamed(context.Background(), "post_idle_global_burst")
	if !ok {
		t.Fatalf("scenario not found")
	}
	if failing.Passed {
		t.Fatalf("threshold 1.0 x capacity should fail a 4x post-idle burst: %+v", failing.Measurements)
	}
	foundFailed := false
	for _, m := range failing.Measurements {
		if !m.Passed {
			foundFailed = true
			if !strings.Contains(m.Threshold, "1.0") {
				t.Fatalf("failed measurement threshold = %q, want configured 1.0 bound", m.Threshold)
			}
		}
	}
	if !foundFailed {
		t.Fatalf("no measurement recorded the configured failure: %+v", failing.Measurements)
	}

	reportScale := DefaultScale()
	reportScale.UniqueKeys = 100
	reportScale.CardinalityKeys = 100
	reportScale.BenchmarkIterations = 100
	reportScale.SustainedRequests = 100
	reportScale.SustainedWorkers = 1
	reportScale.HotKeyRequestsPerWorker = 10
	reportScale.ConfigReloadRequests = 100
	reportScale.Reloads = 2
	reportScale.ManyClients = 2
	report := New(thresholds, reportScale).RunAll(context.Background())
	if report.Passed {
		t.Fatalf("RunAll with strict threshold reported overall pass")
	}
	markdown := report.Markdown()
	if !strings.Contains(markdown, "post_idle_global_burst") || !strings.Contains(markdown, "FAIL") {
		t.Fatalf("markdown report missing failure:\n%s", markdown)
	}
	path := filepath.Join(t.TempDir(), "report.json")
	if err := report.WriteJSON(path); err != nil {
		t.Fatalf("WriteJSON returned error: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read JSON report: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("JSON report is invalid: %v", err)
	}
	if decoded.Passed || len(decoded.Results) == 0 {
		t.Fatalf("decoded report = %+v", decoded)
	}
}
