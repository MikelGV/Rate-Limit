package limiter

import (
	"math"
	"path"
	"strings"
	"sync"
	"time"
)

// Clock is the injected time source for lazy bucket refill.
type Clock interface {
	Now() time.Time
}

// EndpointMatcher matches a normalized request path exactly or by path prefix.
type EndpointMatcher struct {
	Exact  string
	Prefix string
}

func (m EndpointMatcher) Matches(normalizedPath string) bool {
	if m.Exact != "" {
		return normalizedPath == m.Exact
	}
	prefix := m.Prefix
	if prefix == "/" {
		return true
	}
	return normalizedPath == prefix || strings.HasPrefix(normalizedPath, prefix+"/")
}

// Rule is a configured limit with its bucket parameters and endpoint scope.
type Rule struct {
	ID           string
	IdentityType string
	Capacity     int
	RefillRate   float64 // tokens per second
	Scope        string
	Endpoints    []EndpointMatcher
}

func (r Rule) MatchesPath(normalizedPath string) bool {
	if len(r.Endpoints) == 0 {
		return true
	}
	for _, matcher := range r.Endpoints {
		if matcher.Matches(normalizedPath) {
			return true
		}
	}
	return false
}

// NormalizePath cleans a request path for endpoint matching. The query string
// is not part of the path passed by net/http.
func NormalizePath(p string) string {
	if p == "" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return path.Clean(p)
}

// Check pairs one rule with the identity key it is enforced against.
type Check struct {
	Rule        Rule
	IdentityKey string
}

// Decision is the externally observable outcome of a limiter check.
type Decision struct {
	Allowed           bool
	Limit             int
	Remaining         int
	ResetSeconds      int
	RetryAfterSeconds int
}

type bucketKey struct {
	ruleID      string
	identityKey string
}

type bucket struct {
	tokens     float64
	capacity   float64
	refillRate float64
	lastRefill time.Time
}

// Limiter is the pure in-memory token-bucket core. It has no I/O and takes
// all time from the injected clock.
type Limiter struct {
	clock   Clock
	mu      sync.Mutex
	buckets map[bucketKey]*bucket
}

func New(clock Clock) *Limiter {
	return &Limiter{
		clock:   clock,
		buckets: make(map[bucketKey]*bucket),
	}
}

// Check applies one all-or-nothing check across every supplied rule/identity
// key pair. If every bucket has a token, one token is consumed from each. If
// any bucket is empty, nothing is consumed and the request is rejected.
func (l *Limiter) Check(checks []Check) Decision {
	if len(checks) == 0 {
		return Decision{Allowed: true}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.clock.Now()
	buckets := make([]*bucket, len(checks))
	for i, check := range checks {
		key := bucketKey{ruleID: check.Rule.ID, identityKey: check.IdentityKey}
		b := l.buckets[key]
		capacity := float64(check.Rule.Capacity)
		if b == nil {
			b = &bucket{
				tokens:     capacity,
				capacity:   capacity,
				refillRate: check.Rule.RefillRate,
				lastRefill: now,
			}
			l.buckets[key] = b
		} else {
			refill(b, now)
			b.capacity = capacity
			if b.tokens > b.capacity {
				b.tokens = b.capacity
			}
			b.refillRate = check.Rule.RefillRate
		}
		buckets[i] = b
	}

	allowed := true
	for _, b := range buckets {
		if b.tokens < 1-1e-9 {
			allowed = false
			break
		}
	}

	if allowed {
		for _, b := range buckets {
			b.tokens -= 1
			if b.tokens < 0 {
				b.tokens = 0
			}
		}
		selected := selectAllowed(checks, buckets)
		return Decision{
			Allowed:      true,
			Limit:        selected.rule.Capacity,
			Remaining:    floorTokens(selected.bucket.tokens),
			ResetSeconds: ceilWholeSeconds(secondsUntilFull(selected.bucket)),
		}
	}

	selected := selectRejected(checks, buckets)
	return Decision{
		Allowed:           false,
		Limit:             selected.rule.Capacity,
		Remaining:         0,
		ResetSeconds:      ceilWholeSeconds(secondsUntilFull(selected.bucket)),
		RetryAfterSeconds: ceilWholeSeconds(secondsUntilToken(selected.bucket)),
	}
}

type selectedBucket struct {
	rule   Rule
	bucket *bucket
}

func selectAllowed(checks []Check, buckets []*bucket) selectedBucket {
	idx := 0
	for i := 1; i < len(buckets); i++ {
		fi := fillRatio(buckets[i])
		fBest := fillRatio(buckets[idx])
		if fi < fBest || (fi == fBest && checks[i].Rule.ID < checks[idx].Rule.ID) {
			idx = i
		}
	}
	return selectedBucket{rule: checks[idx].Rule, bucket: buckets[idx]}
}

func selectRejected(checks []Check, buckets []*bucket) selectedBucket {
	idx := -1
	for i, b := range buckets {
		if b.tokens >= 1-1e-9 {
			continue
		}
		if idx == -1 {
			idx = i
			continue
		}
		waitI := secondsUntilToken(b)
		waitBest := secondsUntilToken(buckets[idx])
		if waitI > waitBest {
			idx = i
			continue
		}
		if waitI == waitBest {
			fi := fillRatio(b)
			fBest := fillRatio(buckets[idx])
			if fi < fBest || (fi == fBest && checks[i].Rule.ID < checks[idx].Rule.ID) {
				idx = i
			}
		}
	}
	if idx == -1 {
		idx = 0
	}
	return selectedBucket{rule: checks[idx].Rule, bucket: buckets[idx]}
}

func refill(b *bucket, now time.Time) {
	if !now.After(b.lastRefill) {
		// Equal or backward clock jump: zero elapsed time, keep the high-water
		// last-refill timestamp so a backward jump cannot create refill later.
		return
	}
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.refillRate)
	b.lastRefill = now
}

func fillRatio(b *bucket) float64 {
	if b.capacity <= 0 {
		return 0
	}
	return b.tokens / b.capacity
}

func secondsUntilToken(b *bucket) float64 {
	if b.tokens >= 1 {
		return 0
	}
	return (1 - b.tokens) / b.refillRate
}

func secondsUntilFull(b *bucket) float64 {
	if b.tokens >= b.capacity {
		return 0
	}
	return (b.capacity - b.tokens) / b.refillRate
}

func floorTokens(tokens float64) int {
	if tokens < 0 {
		return 0
	}
	return int(math.Floor(tokens + 1e-9))
}

func ceilWholeSeconds(seconds float64) int {
	if seconds <= 0 {
		return 0
	}
	rounded := math.Round(seconds)
	if math.Abs(seconds-rounded) < 1e-9 {
		if rounded < 1 {
			return 1
		}
		return int(rounded)
	}
	ceiling := int(math.Ceil(seconds))
	if ceiling < 1 {
		return 1
	}
	return ceiling
}
