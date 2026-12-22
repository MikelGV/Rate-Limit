package m5

import (
	"net/http"
	"testing"
	"time"
)

// BenchmarkSingleCheck measures the added overhead of one gateway rate-limit
// check. See also the single_check_p99 harness scenario, which reports p99
// against the proposed 1ms target.
func BenchmarkSingleCheck(b *testing.B) {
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
	if status := serveRequest(inst.handler, inst.rec, req); status != http.StatusOK {
		b.Fatalf("warmup status = %d, want 200", status)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if status := serveRequest(inst.handler, inst.rec, req); status != http.StatusOK {
			b.Fatalf("status = %d, want 200", status)
		}
	}
}
