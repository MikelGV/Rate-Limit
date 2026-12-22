package metrics

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

func TestGlobalOvershootHistogramIsCumulativeAndIgnoresInvalidValues(t *testing.T) {
	registry := New()
	registry.ObserveGlobalOvershoot("sustained", 0.8)
	registry.ObserveGlobalOvershoot("sustained", 1.2)
	registry.ObserveGlobalOvershoot("sustained", -1)
	registry.ObserveGlobalOvershoot("sustained", math.NaN())
	registry.ObserveGlobalOvershoot("sustained", math.Inf(1))

	var buf bytes.Buffer
	registry.WritePrometheus(&buf, 0, 0, GlobalStats{})
	output := buf.String()
	for _, want := range []string{
		"# TYPE ratelimit_global_overshoot_ratio histogram",
		`ratelimit_global_overshoot_ratio_bucket{rule="sustained",le="0.5"} 1`,
		`ratelimit_global_overshoot_ratio_bucket{rule="sustained",le="0.9"} 2`,
		`ratelimit_global_overshoot_ratio_bucket{rule="sustained",le="1.25"} 3`,
		`ratelimit_global_overshoot_ratio_bucket{rule="sustained",le="+Inf"} 3`,
		`ratelimit_global_overshoot_ratio_sum{rule="sustained"} 2`,
		`ratelimit_global_overshoot_ratio_count{rule="sustained"} 3`,
	} {
		if !strings.Contains(output, want) {
			t.Errorf("metrics missing %q:\n%s", want, output)
		}
	}
}
