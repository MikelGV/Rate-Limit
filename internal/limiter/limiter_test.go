package limiter

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1_700_000_000, 0).UTC()}
}

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) advance(d time.Duration) { c.now = c.now.Add(d) }

func mustCheck(t *testing.T, l *Limiter, checks []Check) Decision {
	t.Helper()
	return mustCheckCap(t, l, DefaultBucketCap, checks)
}

func mustCheckCap(t *testing.T, l *Limiter, cap int, checks []Check) Decision {
	t.Helper()
	decision, err := l.Check(checks, cap)
	if err != nil {
		t.Fatalf("Check returned error: %v", err)
	}
	return decision
}

func mustPeek(t *testing.T, l *Limiter, checks []Check) Decision {
	t.Helper()
	return mustPeekCap(t, l, DefaultBucketCap, checks)
}

func mustPeekCap(t *testing.T, l *Limiter, cap int, checks []Check) Decision {
	t.Helper()
	decision, err := l.Peek(checks, cap)
	if err != nil {
		t.Fatalf("Peek returned error: %v", err)
	}
	return decision
}

func seedBucket(l *Limiter, rule Rule, identityKey string, tokens float64, now time.Time) {
	key := bucketKey{ruleID: rule.ID, identityKey: identityKey}
	state := &bucket{
		tokens:     tokens,
		capacity:   float64(rule.Capacity),
		refillRate: rule.RefillRate,
		lastRefill: now,
	}
	if _, exists := l.buckets[key]; exists {
		l.buckets[key] = state
		return
	}
	l.insertLocked(key, state, DefaultBucketCap)
}

func TestPeekDoesNotConsumeOrCreateBuckets(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal}
	checks := []Check{{Rule: rule, IdentityKey: "ip:203.0.113.7"}}

	if decision := mustPeek(t, l, checks); !decision.Allowed {
		t.Fatalf("first Peek = rejected, want allowed")
	}
	if len(l.buckets) != 0 {
		t.Fatalf("Peek created %d buckets, want 0", len(l.buckets))
	}
	if decision := mustPeek(t, l, checks); !decision.Allowed {
		t.Fatalf("second Peek = rejected, want allowed")
	}

	if decision := mustCheck(t, l, checks); !decision.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if decision := mustCheck(t, l, checks); decision.Allowed {
		t.Fatalf("second Check = allowed, want rejected")
	}

	// A read-only check of an existing empty bucket must not mutate it.
	seedBucket(l, rule, "ip:203.0.113.8", 0, clk.Now())
	before := *l.buckets[bucketKey{ruleID: rule.ID, identityKey: "ip:203.0.113.8"}]
	emptyChecks := []Check{{Rule: rule, IdentityKey: "ip:203.0.113.8"}}
	if decision := mustPeek(t, l, emptyChecks); decision.Allowed {
		t.Fatalf("Peek of empty bucket = allowed, want rejected")
	}
	after := *l.buckets[bucketKey{ruleID: rule.ID, identityKey: "ip:203.0.113.8"}]
	if after != before {
		t.Fatalf("Peek mutated empty bucket: before=%+v after=%+v", before, after)
	}
}

func TestRejectedCheckDoesNotMutateAnyBucket(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	emptyRule := Rule{ID: "empty", IdentityType: IdentityIP, Capacity: 1, RefillRate: 0.1, Scope: ScopeLocal}
	fullRule := Rule{ID: "full", IdentityType: IdentityUser, Capacity: 2, RefillRate: 1, Scope: ScopeLocal}
	seedBucket(l, emptyRule, "ip:203.0.113.7", 0, clk.Now())
	seedBucket(l, fullRule, "user:alice", 2, clk.Now())

	clk.advance(500 * time.Millisecond)
	emptyKey := bucketKey{ruleID: emptyRule.ID, identityKey: "ip:203.0.113.7"}
	fullKey := bucketKey{ruleID: fullRule.ID, identityKey: "user:alice"}
	emptyBefore := *l.buckets[emptyKey]
	fullBefore := *l.buckets[fullKey]

	decision := mustCheck(t, l, []Check{
		{Rule: emptyRule, IdentityKey: "ip:203.0.113.7"},
		{Rule: fullRule, IdentityKey: "user:alice"},
	})
	if decision.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if got := *l.buckets[emptyKey]; got != emptyBefore {
		t.Errorf("empty bucket mutated on rejection: before=%+v after=%+v", emptyBefore, got)
	}
	if got := *l.buckets[fullKey]; got != fullBefore {
		t.Errorf("full bucket mutated on rejection: before=%+v after=%+v", fullBefore, got)
	}
}

func TestAllowedSelectionUsesSmallestFillRatio(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	loose := Rule{ID: "loose", IdentityType: IdentityUser, Capacity: 10, RefillRate: 1, Scope: ScopeLocal}
	tight := Rule{ID: "tight", IdentityType: IdentityAPIKey, Capacity: 2, RefillRate: 1, Scope: ScopeLocal}
	seedBucket(l, loose, "user:alice", 9, clk.Now())
	seedBucket(l, tight, "apikey:key-1", 1, clk.Now())

	decision := mustCheck(t, l, []Check{
		{Rule: loose, IdentityKey: "user:alice"},
		{Rule: tight, IdentityKey: "apikey:key-1"},
	})
	if !decision.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if decision.Limit != 2 || decision.Remaining != 0 || decision.ResetSeconds != 2 {
		t.Fatalf("selected bucket = {limit:%d remaining:%d reset:%d}, want {2 0 2}", decision.Limit, decision.Remaining, decision.ResetSeconds)
	}
}

func TestAllowedSelectionTieBreaksByRuleID(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	first := Rule{ID: "a-first", IdentityType: IdentityUser, Capacity: 2, RefillRate: 1, Scope: ScopeLocal}
	second := Rule{ID: "b-second", IdentityType: IdentityAPIKey, Capacity: 4, RefillRate: 1, Scope: ScopeLocal}
	// Both buckets land on a 0.5 fill ratio after one token is consumed.
	seedBucket(l, first, "user:alice", 2, clk.Now())
	seedBucket(l, second, "apikey:key-1", 3, clk.Now())

	decision := mustCheck(t, l, []Check{
		{Rule: second, IdentityKey: "apikey:key-1"},
		{Rule: first, IdentityKey: "user:alice"},
	})
	if !decision.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if decision.Limit != 2 || decision.Remaining != 1 || decision.ResetSeconds != 1 {
		t.Fatalf("selected bucket = {limit:%d remaining:%d reset:%d}, want {2 1 1}", decision.Limit, decision.Remaining, decision.ResetSeconds)
	}
}

func TestRejectedSelectionUsesLongestWait(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	fast := Rule{ID: "a-fast", IdentityType: IdentityUser, Capacity: 2, RefillRate: 1, Scope: ScopeLocal}
	slow := Rule{ID: "b-slow", IdentityType: IdentityAPIKey, Capacity: 2, RefillRate: 0.5, Scope: ScopeLocal}
	seedBucket(l, fast, "user:alice", 0, clk.Now())
	seedBucket(l, slow, "apikey:key-1", 0, clk.Now())

	decision := mustCheck(t, l, []Check{
		{Rule: fast, IdentityKey: "user:alice"},
		{Rule: slow, IdentityKey: "apikey:key-1"},
	})
	if decision.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if decision.Limit != 2 || decision.Remaining != 0 || decision.ResetSeconds != 4 || decision.RetryAfterSeconds != 2 {
		t.Fatalf("selected bucket = {limit:%d remaining:%d reset:%d retry:%d}, want {2 0 4 2}", decision.Limit, decision.Remaining, decision.ResetSeconds, decision.RetryAfterSeconds)
	}
}

func TestRejectedSelectionTieBreaksBySmallestFillRatio(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	// Both buckets need one second to reach a token, but one is closer to full.
	half := Rule{ID: "a-half", IdentityType: IdentityUser, Capacity: 2, RefillRate: 0.5, Scope: ScopeLocal}
	empty := Rule{ID: "b-empty", IdentityType: IdentityAPIKey, Capacity: 2, RefillRate: 1, Scope: ScopeLocal}
	seedBucket(l, half, "user:alice", 0.5, clk.Now())
	seedBucket(l, empty, "apikey:key-1", 0, clk.Now())

	decision := mustCheck(t, l, []Check{
		{Rule: half, IdentityKey: "user:alice"},
		{Rule: empty, IdentityKey: "apikey:key-1"},
	})
	if decision.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if decision.Limit != 2 || decision.Remaining != 0 || decision.ResetSeconds != 2 || decision.RetryAfterSeconds != 1 {
		t.Fatalf("selected bucket = {limit:%d remaining:%d reset:%d retry:%d}, want {2 0 2 1}", decision.Limit, decision.Remaining, decision.ResetSeconds, decision.RetryAfterSeconds)
	}
}

func TestBucketCapEvictsLeastRecentlyUsedAndRecreatedBucketStartsFull(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 2, RefillRate: 0.001, Scope: ScopeLocal}
	checkA := Check{Rule: rule, IdentityKey: "ip:203.0.113.1"}
	checkB := Check{Rule: rule, IdentityKey: "ip:203.0.113.2"}
	checkC := Check{Rule: rule, IdentityKey: "ip:203.0.113.3"}

	// Drain A completely so an evicted bucket can be distinguished from a
	// stale one by whether the next request is admitted.
	for i := 0; i < 2; i++ {
		if decision := mustCheckCap(t, l, 2, []Check{checkA}); !decision.Allowed {
			t.Fatalf("drain request %d = rejected, want allowed", i+1)
		}
	}
	if decision := mustCheckCap(t, l, 2, []Check{checkB}); !decision.Allowed {
		t.Fatalf("request B = rejected, want allowed")
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 0 {
		t.Fatalf("stats after A and B = %+v, want active=2 evictions=0", stats)
	}

	// C is new and the table is at cap, so the least-recently-used bucket (A)
	// is evicted.
	if decision := mustCheckCap(t, l, 2, []Check{checkC}); !decision.Allowed {
		t.Fatalf("request C = rejected, want allowed")
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 1 {
		t.Fatalf("stats after C = %+v, want active=2 evictions=1", stats)
	}

	// Recreating A starts it full, so it is admitted with capacity-1 remaining.
	recreated := mustCheckCap(t, l, 2, []Check{checkA})
	if !recreated.Allowed {
		t.Fatalf("recreated A = rejected, want allowed from a full bucket")
	}
	if recreated.Limit != 2 || recreated.Remaining != 1 {
		t.Fatalf("recreated A decision = {limit:%d remaining:%d}, want {2 1}", recreated.Limit, recreated.Remaining)
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 2 {
		t.Fatalf("stats after recreating A = %+v, want active=2 evictions=2", stats)
	}
}

func TestBucketCapEvictionUsesRecencyNotInsertionOrder(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 2, RefillRate: 0.001, Scope: ScopeLocal}
	checkA := Check{Rule: rule, IdentityKey: "ip:203.0.113.1"}
	checkB := Check{Rule: rule, IdentityKey: "ip:203.0.113.2"}
	checkC := Check{Rule: rule, IdentityKey: "ip:203.0.113.3"}

	// A is inserted first but used again after B, making B the LRU bucket.
	if decision := mustCheckCap(t, l, 2, []Check{checkA}); !decision.Allowed {
		t.Fatalf("first A = rejected, want allowed")
	}
	if decision := mustCheckCap(t, l, 2, []Check{checkB}); !decision.Allowed {
		t.Fatalf("B = rejected, want allowed")
	}
	if decision := mustCheckCap(t, l, 2, []Check{checkA}); !decision.Allowed {
		t.Fatalf("second A = rejected, want allowed")
	}
	if decision := mustCheckCap(t, l, 2, []Check{checkC}); !decision.Allowed {
		t.Fatalf("C = rejected, want allowed")
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 1 {
		t.Fatalf("stats after C = %+v, want active=2 evictions=1", stats)
	}

	// A must still hold its drained state (rejected), proving B was evicted.
	if decision := mustCheckCap(t, l, 2, []Check{checkA}); decision.Allowed {
		t.Fatalf("A = allowed after C, want rejected; LRU should have evicted B, not A")
	}
	// B was evicted and recreated full, not stale with one token left.
	recreatedB := mustCheckCap(t, l, 2, []Check{checkB})
	if !recreatedB.Allowed {
		t.Fatalf("recreated B = rejected, want allowed")
	}
	if recreatedB.Remaining != 1 {
		t.Fatalf("recreated B Remaining = %d, want 1 from a full bucket", recreatedB.Remaining)
	}
}

func TestLowerBucketCapOnCheckEvictsLeastRecentlyUsed(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 2, RefillRate: 0.001, Scope: ScopeLocal}
	checkA := Check{Rule: rule, IdentityKey: "ip:203.0.113.1"}
	checkB := Check{Rule: rule, IdentityKey: "ip:203.0.113.2"}
	checkC := Check{Rule: rule, IdentityKey: "ip:203.0.113.3"}
	for _, check := range []Check{checkA, checkB, checkC} {
		if decision := mustCheckCap(t, l, 3, []Check{check}); !decision.Allowed {
			t.Fatalf("%s = rejected, want allowed", check.IdentityKey)
		}
	}

	if decision := mustCheckCap(t, l, 2, []Check{checkC}); !decision.Allowed {
		t.Fatalf("C under lower cap = rejected, want allowed")
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 1 {
		t.Fatalf("stats after lowering cap = %+v, want active=2 evictions=1", stats)
	}

	recreatedA := mustCheckCap(t, l, 2, []Check{checkA})
	if !recreatedA.Allowed || recreatedA.Remaining != 1 {
		t.Fatalf("recreated A = %+v, want allowed with remaining 1", recreatedA)
	}
	if stats := l.Stats(); stats.ActiveBuckets != 2 || stats.Evictions != 2 {
		t.Fatalf("stats after recreating A = %+v, want active=2 evictions=2", stats)
	}
}

func TestRejectedCheckDoesNotCreateOrEvictBuckets(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	emptyRule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 1, RefillRate: 0.001, Scope: ScopeLocal}
	seedBucket(l, emptyRule, "ip:203.0.113.1", 0, clk.Now())

	decision := mustCheckCap(t, l, 1, []Check{
		{Rule: emptyRule, IdentityKey: "ip:203.0.113.1"},
		{Rule: emptyRule, IdentityKey: "ip:203.0.113.2"},
	})
	if decision.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if stats := l.Stats(); stats.ActiveBuckets != 1 || stats.Evictions != 0 {
		t.Fatalf("stats after rejection = %+v, want active=1 evictions=0", stats)
	}
	if _, exists := l.buckets[bucketKey{ruleID: emptyRule.ID, identityKey: "ip:203.0.113.2"}]; exists {
		t.Fatalf("rejected check created a new bucket")
	}
}

func TestInvalidCheckAndCorruptBucketReturnErrors(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)

	badCapacity := Rule{ID: "bad", IdentityType: IdentityIP, Capacity: 0, RefillRate: 1, Scope: ScopeLocal}
	if _, err := l.Check([]Check{{Rule: badCapacity, IdentityKey: "ip:203.0.113.7"}}, DefaultBucketCap); !errors.Is(err, ErrInvalidCheck) {
		t.Fatalf("Check invalid capacity error = %v, want ErrInvalidCheck", err)
	}
	badRefill := Rule{ID: "bad-refill", IdentityType: IdentityIP, Capacity: 1, RefillRate: math.NaN(), Scope: ScopeLocal}
	if _, err := l.Peek([]Check{{Rule: badRefill, IdentityKey: "ip:203.0.113.7"}}, DefaultBucketCap); !errors.Is(err, ErrInvalidCheck) {
		t.Fatalf("Peek invalid refill error = %v, want ErrInvalidCheck", err)
	}

	rule := Rule{ID: "corrupt", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal}
	seedBucket(l, rule, "ip:203.0.113.7", math.NaN(), clk.Now())
	if _, err := l.Check([]Check{{Rule: rule, IdentityKey: "ip:203.0.113.7"}}, DefaultBucketCap); !errors.Is(err, ErrCorruptBucket) {
		t.Fatalf("Check corrupt bucket error = %v, want ErrCorruptBucket", err)
	}
}

func TestConcurrentChecksAndBucketCapChanges(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 10, RefillRate: 1, Scope: ScopeLocal}
	caps := []int{4, 8, 16}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("ip:203.0.113.%d", (worker+i)%32)
				cap := caps[i%len(caps)]
				if _, err := l.Check([]Check{{Rule: rule, IdentityKey: key}}, cap); err != nil {
					errs <- err
					return
				}
				if _, err := l.Peek([]Check{{Rule: rule, IdentityKey: key}}, cap); err != nil {
					errs <- err
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent limiter call returned error: %v", err)
	}

	mustCheckCap(t, l, 8, []Check{{Rule: rule, IdentityKey: "ip:203.0.113.99"}})
	if stats := l.Stats(); stats.ActiveBuckets > 8 {
		t.Fatalf("ActiveBuckets = %d, want <= 8", stats.ActiveBuckets)
	}
}

func TestOffRuleCreatesNoBucketsAndMakesNoDecision(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	off := Rule{ID: "off", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal, Mode: RuleModeOff}
	if _, err := l.Check([]Check{{Rule: off, IdentityKey: "ip:203.0.113.7"}}, DefaultBucketCap); err != nil {
		t.Fatalf("Check off rule returned error: %v", err)
	}
	if _, err := l.Peek([]Check{{Rule: off, IdentityKey: "ip:203.0.113.7"}}, DefaultBucketCap); err != nil {
		t.Fatalf("Peek off rule returned error: %v", err)
	}
	if stats := l.Stats(); stats.ActiveBuckets != 0 {
		t.Fatalf("off rule created %d buckets, want 0", stats.ActiveBuckets)
	}
}

func TestPruneRulesDropsBucketsForInactiveRules(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	keep := Rule{ID: "keep", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal}
	drop := Rule{ID: "drop", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal}
	mustCheck(t, l, []Check{
		{Rule: keep, IdentityKey: "ip:203.0.113.1"},
		{Rule: drop, IdentityKey: "ip:203.0.113.2"},
	})
	l.PruneRules(map[string]struct{}{"keep": {}})
	if stats := l.Stats(); stats.ActiveBuckets != 1 || stats.Evictions != 0 {
		t.Fatalf("stats after prune = %+v, want active=1 evictions=0", stats)
	}
	// The kept bucket still holds its consumed state.
	if decision := mustCheck(t, l, []Check{{Rule: keep, IdentityKey: "ip:203.0.113.1"}}); decision.Allowed {
		t.Fatalf("kept bucket was not preserved by PruneRules")
	}
}

func TestHeaderRoundingFloorsRemainingAndCeilsResetAndRetry(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	allowedRule := Rule{ID: "allowed", IdentityType: IdentityUser, Capacity: 10, RefillRate: 0.5, Scope: ScopeLocal}
	seedBucket(l, allowedRule, "user:alice", 2.7, clk.Now())

	allowed := mustCheck(t, l, []Check{{Rule: allowedRule, IdentityKey: "user:alice"}})
	if !allowed.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if allowed.Remaining != 1 || allowed.ResetSeconds != 17 {
		t.Fatalf("allowed headers = {remaining:%d reset:%d}, want {1 17}", allowed.Remaining, allowed.ResetSeconds)
	}

	rejectedRule := Rule{ID: "rejected", IdentityType: IdentityIP, Capacity: 2, RefillRate: 0.25, Scope: ScopeLocal}
	seedBucket(l, rejectedRule, "ip:203.0.113.7", 0.1, clk.Now())
	rejected := mustCheck(t, l, []Check{{Rule: rejectedRule, IdentityKey: "ip:203.0.113.7"}})
	if rejected.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if rejected.Remaining != 0 || rejected.ResetSeconds != 8 || rejected.RetryAfterSeconds != 4 {
		t.Fatalf("rejected headers = {remaining:%d reset:%d retry:%d}, want {0 8 4}", rejected.Remaining, rejected.ResetSeconds, rejected.RetryAfterSeconds)
	}
}

func TestUpdateRefillRatesRefillsAtOldRateThenSwitches(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "global", IdentityType: IdentityIP, Capacity: 10, RefillRate: 1, Scope: ScopeGlobal}
	key := "ip:203.0.113.7"
	seedBucket(l, rule, key, 0, clk.Now())

	clk.advance(2 * time.Second)
	l.UpdateRefillRates(clk.Now(), map[string]func(string) float64{
		"global": func(string) float64 { return 0.5 },
	})
	// 2s at the old rate 1 refilled 2 tokens before switching to 0.5/s.
	effective := rule
	effective.RefillRate = 0.5
	decision := mustCheck(t, l, []Check{{Rule: effective, IdentityKey: key}})
	if !decision.Allowed || decision.Limit != 10 || decision.Remaining != 1 || decision.ResetSeconds != 18 {
		t.Fatalf("decision after rate switch = %+v, want allowed limit=10 remaining=1 reset=18", decision)
	}

	// An unchanged rate leaves the bucket untouched.
	before := *l.buckets[bucketKey{ruleID: rule.ID, identityKey: key}]
	clk.advance(time.Second)
	l.UpdateRefillRates(clk.Now(), map[string]func(string) float64{
		"global": func(string) float64 { return 0.5 },
	})
	after := *l.buckets[bucketKey{ruleID: rule.ID, identityKey: key}]
	if after != before {
		t.Fatalf("unchanged rate mutated bucket: before=%+v after=%+v", before, after)
	}
}
