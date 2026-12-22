package limiter

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentSingleAndMultiKeyChecksStayBounded(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	ipRule := Rule{ID: "ip", IdentityType: IdentityIP, Capacity: 10, RefillRate: 1, Scope: ScopeLocal}
	userRule := Rule{ID: "user", IdentityType: IdentityUser, Capacity: 10, RefillRate: 1, Scope: ScopeLocal}

	const capacity = 10
	const workers = 16
	const iterations = 200

	var singleAllowed, multiAllowed int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				var checks []Check
				if (worker+i)%2 == 0 {
					checks = []Check{{Rule: ipRule, IdentityKey: "ip:203.0.113.1"}}
				} else {
					checks = []Check{
						{Rule: ipRule, IdentityKey: "ip:203.0.113.2"},
						{Rule: userRule, IdentityKey: "user:alice"},
					}
				}
				decision, err := l.Check(checks, DefaultBucketCap)
				if err != nil {
					errs <- err
					return
				}
				if !decision.Allowed {
					continue
				}
				if len(checks) == 1 {
					atomic.AddInt64(&singleAllowed, 1)
				} else {
					atomic.AddInt64(&multiAllowed, 1)
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Check returned error: %v", err)
	}

	if got := atomic.LoadInt64(&singleAllowed); got > capacity || got == 0 {
		t.Fatalf("single-key allowed = %d, want within [1, %d] at a fixed clock", got, capacity)
	}
	if got := atomic.LoadInt64(&multiAllowed); got > capacity || got == 0 {
		t.Fatalf("multi-key allowed = %d, want within [1, %d] at a fixed clock", got, capacity)
	}
	for key, state := range l.buckets {
		if state.tokens < -1e-9 || state.tokens > state.capacity+1e-9 {
			t.Fatalf("bucket %+v tokens = %v, want within [0, %v]", key, state.tokens, state.capacity)
		}
	}
}

func TestConcurrentChecksAndDirectiveUpdates(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "global", IdentityType: IdentityIP, Capacity: 10, RefillRate: 1, Scope: ScopeGlobal}

	const workers = 8
	const iterations = 200
	rates := []float64{0.25, 0.5, 1, 2}

	var wg sync.WaitGroup
	errs := make(chan error, workers+1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			rate := rates[i%len(rates)]
			l.UpdateRefillRates(clk.Now(), map[string]func(string) float64{
				rule.ID: func(string) float64 { return rate },
			})
		}
	}()

	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("ip:203.0.113.%d", (worker+i)%workers+1)
				checks := []Check{{Rule: rule, IdentityKey: key}}
				if i%3 == 0 {
					if _, err := l.Peek(checks, DefaultBucketCap); err != nil {
						errs <- err
						return
					}
				}
				if _, err := l.Check(checks, DefaultBucketCap); err != nil {
					errs <- err
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent check/document update returned error: %v", err)
	}

	for key := range l.buckets {
		ratio, ok := l.FillRatio(rule.ID, key.identityKey)
		if !ok || ratio < 0 || ratio > 1 {
			t.Fatalf("bucket %+v fill ratio = %v (ok=%v), want within [0, 1]", key, ratio, ok)
		}
	}
}
