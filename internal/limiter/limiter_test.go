package limiter

import (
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

func seedBucket(l *Limiter, rule Rule, identityKey string, tokens float64, now time.Time) {
	l.buckets[bucketKey{ruleID: rule.ID, identityKey: identityKey}] = &bucket{
		tokens:     tokens,
		capacity:   float64(rule.Capacity),
		refillRate: rule.RefillRate,
		lastRefill: now,
	}
}

func TestPeekDoesNotConsumeOrCreateBuckets(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	rule := Rule{ID: "r", IdentityType: IdentityIP, Capacity: 1, RefillRate: 1, Scope: ScopeLocal}
	checks := []Check{{Rule: rule, IdentityKey: "ip:203.0.113.7"}}

	if decision := l.Peek(checks); !decision.Allowed {
		t.Fatalf("first Peek = rejected, want allowed")
	}
	if len(l.buckets) != 0 {
		t.Fatalf("Peek created %d buckets, want 0", len(l.buckets))
	}
	if decision := l.Peek(checks); !decision.Allowed {
		t.Fatalf("second Peek = rejected, want allowed")
	}

	if decision := l.Check(checks); !decision.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if decision := l.Check(checks); decision.Allowed {
		t.Fatalf("second Check = allowed, want rejected")
	}

	// A read-only check of an existing empty bucket must not mutate it.
	seedBucket(l, rule, "ip:203.0.113.8", 0, clk.Now())
	before := *l.buckets[bucketKey{ruleID: rule.ID, identityKey: "ip:203.0.113.8"}]
	emptyChecks := []Check{{Rule: rule, IdentityKey: "ip:203.0.113.8"}}
	if decision := l.Peek(emptyChecks); decision.Allowed {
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

	decision := l.Check([]Check{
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

	decision := l.Check([]Check{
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

	decision := l.Check([]Check{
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

	decision := l.Check([]Check{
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

	decision := l.Check([]Check{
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

func TestHeaderRoundingFloorsRemainingAndCeilsResetAndRetry(t *testing.T) {
	clk := newFakeClock()
	l := New(clk)
	allowedRule := Rule{ID: "allowed", IdentityType: IdentityUser, Capacity: 10, RefillRate: 0.5, Scope: ScopeLocal}
	seedBucket(l, allowedRule, "user:alice", 2.7, clk.Now())

	allowed := l.Check([]Check{{Rule: allowedRule, IdentityKey: "user:alice"}})
	if !allowed.Allowed {
		t.Fatalf("Check = rejected, want allowed")
	}
	if allowed.Remaining != 1 || allowed.ResetSeconds != 17 {
		t.Fatalf("allowed headers = {remaining:%d reset:%d}, want {1 17}", allowed.Remaining, allowed.ResetSeconds)
	}

	rejectedRule := Rule{ID: "rejected", IdentityType: IdentityIP, Capacity: 2, RefillRate: 0.25, Scope: ScopeLocal}
	seedBucket(l, rejectedRule, "ip:203.0.113.7", 0.1, clk.Now())
	rejected := l.Check([]Check{{Rule: rejectedRule, IdentityKey: "ip:203.0.113.7"}})
	if rejected.Allowed {
		t.Fatalf("Check = allowed, want rejected")
	}
	if rejected.Remaining != 0 || rejected.ResetSeconds != 8 || rejected.RetryAfterSeconds != 4 {
		t.Fatalf("rejected headers = {remaining:%d reset:%d retry:%d}, want {0 8 4}", rejected.Remaining, rejected.ResetSeconds, rejected.RetryAfterSeconds)
	}
}
