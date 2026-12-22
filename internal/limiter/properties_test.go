package limiter

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

func TestPropertyAllowedBoundAndTokenRange(t *testing.T) {
	const seeds = 50
	const stepsPerSeed = 200

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		clk := newFakeClock()
		l := New(clk)
		capacity := 1 + rng.Intn(20)
		refillRate := 0.1 + rng.Float64()*5
		rule := Rule{
			ID:           "r",
			IdentityType: IdentityIP,
			Capacity:     capacity,
			RefillRate:   refillRate,
			Scope:        ScopeLocal,
		}
		key := "ip:203.0.113.7"
		start := clk.Now()
		allowed := 0

		for step := 0; step < stepsPerSeed; step++ {
			if rng.Intn(3) == 0 {
				clk.advance(time.Duration(rng.Intn(2500)) * time.Millisecond)
			}
			check := []Check{{Rule: rule, IdentityKey: key}}
			if rng.Intn(4) == 0 {
				_ = mustPeek(t, l, check)
			}
			decision := mustCheck(t, l, check)
			if decision.Allowed {
				allowed++
			}
			if decision.Remaining < 0 || decision.Limit != capacity {
				t.Fatalf("seed %d step %d: decision = %+v, want remainder >= 0 and limit %d", seed, step, decision, capacity)
			}
			if state, ok := l.buckets[bucketKey{ruleID: rule.ID, identityKey: key}]; ok {
				if state.tokens < -1e-9 || state.tokens > float64(capacity)+1e-9 {
					t.Fatalf("seed %d step %d: tokens = %v, want within [0, %d]", seed, step, state.tokens, capacity)
				}
				if ratio, ok := l.FillRatio(rule.ID, key); !ok || ratio < 0 || ratio > 1 {
					t.Fatalf("seed %d step %d: fill ratio = %v (ok=%v), want within [0, 1]", seed, step, ratio, ok)
				}
			}
		}

		elapsed := clk.Now().Sub(start).Seconds()
		bound := float64(capacity) + refillRate*elapsed
		if float64(allowed) > bound+1e-6 {
			t.Fatalf("seed %d: allowed = %d over %.6fs, want <= capacity + refill_rate * T = %v", seed, allowed, elapsed, bound)
		}
	}
}

func TestPropertyRejectedCheckLeavesBucketsUnchanged(t *testing.T) {
	const seeds = 50

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		clk := newFakeClock()
		l := New(clk)
		emptyRule := Rule{
			ID:           "empty",
			IdentityType: IdentityIP,
			Capacity:     1 + rng.Intn(5),
			RefillRate:   0.5 + rng.Float64()*2,
			Scope:        ScopeLocal,
		}
		fullRule := Rule{
			ID:           "full",
			IdentityType: IdentityUser,
			Capacity:     1 + rng.Intn(5),
			RefillRate:   0.5 + rng.Float64()*2,
			Scope:        ScopeLocal,
		}
		missingRule := Rule{
			ID:           "missing",
			IdentityType: IdentityAPIKey,
			Capacity:     1 + rng.Intn(5),
			RefillRate:   0.5 + rng.Float64()*2,
			Scope:        ScopeLocal,
		}
		clk.advance(time.Duration(rng.Intn(1000)) * time.Millisecond)
		seedBucket(l, emptyRule, "ip:203.0.113.1", rng.Float64()*0.5, clk.Now())
		seedBucket(l, fullRule, "user:alice", 1+rng.Float64()*float64(fullRule.Capacity-1), clk.Now())

		before := make(map[bucketKey]bucket, len(l.buckets))
		for key, state := range l.buckets {
			before[key] = *state
		}
		beforeEvictions := l.evicted

		decision, err := l.Check([]Check{
			{Rule: emptyRule, IdentityKey: "ip:203.0.113.1"},
			{Rule: fullRule, IdentityKey: "user:alice"},
			{Rule: missingRule, IdentityKey: "apikey:key-1"},
		}, DefaultBucketCap)
		if err != nil {
			t.Fatalf("seed %d: Check returned error: %v", seed, err)
		}
		if decision.Allowed {
			t.Fatalf("seed %d: Check = allowed, want rejected because one bucket is empty", seed)
		}
		if len(l.buckets) != len(before) {
			t.Fatalf("seed %d: active buckets = %d, want %d after rejection", seed, len(l.buckets), len(before))
		}
		if l.evicted != beforeEvictions {
			t.Fatalf("seed %d: evictions = %d, want unchanged %d", seed, l.evicted, beforeEvictions)
		}
		for key, want := range before {
			got, ok := l.buckets[key]
			if !ok {
				t.Fatalf("seed %d: bucket %+v disappeared on rejection", seed, key)
			}
			if got.tokens != want.tokens || got.capacity != want.capacity ||
				got.refillRate != want.refillRate || !got.lastRefill.Equal(want.lastRefill) {
				t.Fatalf("seed %d: bucket %+v mutated on rejection: before=%+v after=%+v", seed, key, want, *got)
			}
		}
		for key := range l.buckets {
			if _, existed := before[key]; !existed {
				t.Fatalf("seed %d: rejected check created bucket %+v", seed, key)
			}
		}
	}
}

func TestPropertyRefillNeverExceedsCapacityOrGoesNegative(t *testing.T) {
	const seeds = 25

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		clk := newFakeClock()
		l := New(clk)
		capacity := 1 + rng.Intn(25)
		rule := Rule{
			ID:           "r",
			IdentityType: IdentityIP,
			Capacity:     capacity,
			RefillRate:   0.25 + rng.Float64()*4,
			Scope:        ScopeLocal,
		}
		key := "ip:203.0.113.9"
		state := &bucket{
			tokens:     float64(capacity),
			capacity:   float64(capacity),
			refillRate: rule.RefillRate,
			lastRefill: clk.Now(),
		}
		l.insertLocked(bucketKey{ruleID: rule.ID, identityKey: key}, state, DefaultBucketCap)

		for step := 0; step < 100; step++ {
			if rng.Intn(3) == 0 {
				clk.advance(time.Duration(rng.Intn(3000)) * time.Millisecond)
			}
			_ = mustCheck(t, l, []Check{{Rule: rule, IdentityKey: key}})
			got := l.buckets[bucketKey{ruleID: rule.ID, identityKey: key}]
			if got.tokens < -1e-9 || got.tokens > float64(capacity)+1e-9 || math.IsNaN(got.tokens) {
				t.Fatalf("seed %d step %d: tokens = %v, want within [0, %d]", seed, step, got.tokens, capacity)
			}
		}
	}
}
