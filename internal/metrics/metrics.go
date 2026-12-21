// Package metrics holds the gateway's operational metrics and renders them in
// the Prometheus text exposition format. Labels are limited to rule, outcome,
// and failure reason; identity values are never used as labels.
package metrics

import (
	"bytes"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// DefaultCheckDurationBuckets are histogram upper bounds in seconds.
var DefaultCheckDurationBuckets = []float64{
	0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001,
	0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

type decisionLabel struct {
	rule    string
	outcome string
}

// GlobalStats are gateway control-plane health values supplied at scrape time.
type GlobalStats struct {
	HotKeys              int
	ActiveDirectives     int
	GlobalSyncAgeSeconds float64
	DirectivesStale      bool
}

// Registry collects gateway metrics safely across concurrent requests.
type Registry struct {
	mu sync.Mutex

	decisions   map[decisionLabel]uint64
	wouldReject map[string]uint64
	failOpen    map[string]uint64

	checkBounds []float64
	checkCounts []uint64
	checkCount  uint64
	checkSum    float64

	configVersion        uint64
	configReloadFailures uint64
}

// New returns an empty metrics registry.
func New() *Registry {
	bounds := append([]float64(nil), DefaultCheckDurationBuckets...)
	return &Registry{
		decisions:   make(map[decisionLabel]uint64),
		wouldReject: make(map[string]uint64),
		failOpen:    make(map[string]uint64),
		checkBounds: bounds,
		checkCounts: make([]uint64, len(bounds)),
	}
}

// IncDecision increments the decision counter for a rule and outcome.
func (r *Registry) IncDecision(rule, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.decisions[decisionLabel{rule: rule, outcome: outcome}]++
}

// IncWouldReject increments the shadow-mode would-reject counter for a rule.
func (r *Registry) IncWouldReject(rule string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.wouldReject[rule]++
}

// ObserveCheckDuration records one check duration observation in seconds.
func (r *Registry) ObserveCheckDuration(seconds float64) {
	if seconds < 0 || seconds != seconds {
		seconds = 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkCount++
	r.checkSum += seconds
	for i, bound := range r.checkBounds {
		if seconds <= bound {
			r.checkCounts[i]++
			return
		}
	}
}

// EnsureFailOpenReason creates a zero-valued fail-open series for reason so it
// is visible before the first event.
func (r *Registry) EnsureFailOpenReason(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.failOpen[reason]; !ok {
		r.failOpen[reason] = 0
	}
}

// IncFailOpen increments the fail-open counter for a reason.
func (r *Registry) IncFailOpen(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failOpen[reason]++
}

// SetConfigVersion records the active config version.
func (r *Registry) SetConfigVersion(version uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.configVersion = version
}

// IncConfigReloadFailure increments the failed config load/reload counter.
func (r *Registry) IncConfigReloadFailure() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.configReloadFailures++
}

// WritePrometheus writes the current metrics snapshot in Prometheus text
// format. activeBuckets and evictions are supplied by the limiter snapshot;
// global values come from the control-plane state at scrape time.
func (r *Registry) WritePrometheus(buf *bytes.Buffer, activeBuckets int, evictions uint64, global GlobalStats) {
	r.mu.Lock()
	defer r.mu.Unlock()

	buf.WriteString("# HELP ratelimit_decisions_total Total rate limit decisions by rule and outcome.\n")
	buf.WriteString("# TYPE ratelimit_decisions_total counter\n")
	decisionKeys := make([]decisionLabel, 0, len(r.decisions))
	for key := range r.decisions {
		decisionKeys = append(decisionKeys, key)
	}
	sort.Slice(decisionKeys, func(i, j int) bool {
		if decisionKeys[i].rule != decisionKeys[j].rule {
			return decisionKeys[i].rule < decisionKeys[j].rule
		}
		return decisionKeys[i].outcome < decisionKeys[j].outcome
	})
	for _, key := range decisionKeys {
		fmt.Fprintf(buf, "ratelimit_decisions_total{rule=\"%s\",outcome=\"%s\"} %d\n",
			escapeLabel(key.rule), escapeLabel(key.outcome), r.decisions[key])
	}

	buf.WriteString("# HELP ratelimit_would_reject_total Shadow-mode would-reject decisions by rule.\n")
	buf.WriteString("# TYPE ratelimit_would_reject_total counter\n")
	for _, rule := range sortedKeys(r.wouldReject) {
		fmt.Fprintf(buf, "ratelimit_would_reject_total{rule=\"%s\"} %d\n",
			escapeLabel(rule), r.wouldReject[rule])
	}

	buf.WriteString("# HELP ratelimit_check_duration_seconds Added latency of limiter checks.\n")
	buf.WriteString("# TYPE ratelimit_check_duration_seconds histogram\n")
	var cumulative uint64
	for i, bound := range r.checkBounds {
		cumulative += r.checkCounts[i]
		fmt.Fprintf(buf, "ratelimit_check_duration_seconds_bucket{le=\"%s\"} %d\n",
			formatFloat(bound), cumulative)
	}
	fmt.Fprintf(buf, "ratelimit_check_duration_seconds_bucket{le=\"+Inf\"} %d\n", r.checkCount)
	fmt.Fprintf(buf, "ratelimit_check_duration_seconds_sum %s\n", formatFloat(r.checkSum))
	fmt.Fprintf(buf, "ratelimit_check_duration_seconds_count %d\n", r.checkCount)

	buf.WriteString("# HELP ratelimit_active_buckets Current number of active buckets.\n")
	buf.WriteString("# TYPE ratelimit_active_buckets gauge\n")
	fmt.Fprintf(buf, "ratelimit_active_buckets %d\n", activeBuckets)

	buf.WriteString("# HELP ratelimit_evictions_total Total number of evicted buckets.\n")
	buf.WriteString("# TYPE ratelimit_evictions_total counter\n")
	fmt.Fprintf(buf, "ratelimit_evictions_total %d\n", evictions)

	buf.WriteString("# HELP ratelimit_failopen_total Times rate-limit protection was bypassed.\n")
	buf.WriteString("# TYPE ratelimit_failopen_total counter\n")
	for _, reason := range sortedKeys(r.failOpen) {
		fmt.Fprintf(buf, "ratelimit_failopen_total{reason=\"%s\"} %d\n",
			escapeLabel(reason), r.failOpen[reason])
	}

	buf.WriteString("# HELP ratelimit_config_version Version of the active config.\n")
	buf.WriteString("# TYPE ratelimit_config_version gauge\n")
	fmt.Fprintf(buf, "ratelimit_config_version %d\n", r.configVersion)

	buf.WriteString("# HELP ratelimit_config_reload_failures_total Total failed config loads or reloads.\n")
	buf.WriteString("# TYPE ratelimit_config_reload_failures_total counter\n")
	fmt.Fprintf(buf, "ratelimit_config_reload_failures_total %d\n", r.configReloadFailures)

	buf.WriteString("# HELP ratelimit_hot_keys Number of hot keys reported in the last exchange.\n")
	buf.WriteString("# TYPE ratelimit_hot_keys gauge\n")
	fmt.Fprintf(buf, "ratelimit_hot_keys %d\n", global.HotKeys)

	buf.WriteString("# HELP ratelimit_directives_active Number of unexpired directives held for this instance.\n")
	buf.WriteString("# TYPE ratelimit_directives_active gauge\n")
	fmt.Fprintf(buf, "ratelimit_directives_active %d\n", global.ActiveDirectives)

	buf.WriteString("# HELP ratelimit_global_sync_age_seconds Time since the last successful report/directive exchange.\n")
	buf.WriteString("# TYPE ratelimit_global_sync_age_seconds gauge\n")
	fmt.Fprintf(buf, "ratelimit_global_sync_age_seconds %s\n", formatFloat(global.GlobalSyncAgeSeconds))

	buf.WriteString("# HELP ratelimit_directives_stale Whether an enabled global rule has gone more than 10 sync intervals without a successful controller exchange.\n")
	buf.WriteString("# TYPE ratelimit_directives_stale gauge\n")
	stale := 0
	if global.DirectivesStale {
		stale = 1
	}
	fmt.Fprintf(buf, "ratelimit_directives_stale %d\n", stale)
}

func sortedKeys(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	value = strings.ReplaceAll(value, `"`, `\"`)
	return value
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'g', -1, 64)
}
