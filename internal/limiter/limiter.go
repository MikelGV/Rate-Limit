package limiter

import (
	"math"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/clock"
)

// IdentityType is the category of an identity extracted from a request.
type IdentityType string

const (
	IdentityUser   IdentityType = "user"
	IdentityIP     IdentityType = "ip"
	IdentityAPIKey IdentityType = "apikey"
)

// Scope is whether a rule is enforced independently per instance or shared
// across instances by the control plane.
type Scope string

const (
	ScopeLocal Scope = "local"
)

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
	IdentityType IdentityType
	Capacity     int
	RefillRate   float64 // tokens per second
	Scope        Scope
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

type stagedBucket struct {
	check Check
	key   bucketKey
	state bucket
}

// Limiter is the pure in-memory token-bucket core. It has no I/O and takes
// all time from the injected clock.
type Limiter struct {
	clock   clock.Clock
	mu      sync.Mutex
	buckets map[bucketKey]*bucket
}

func New(clock clock.Clock) *Limiter {
	return &Limiter{
		clock:   clock,
		buckets: make(map[bucketKey]*bucket),
	}
}

// Check applies one all-or-nothing check across every supplied rule/identity
// key pair. If every bucket has a token, one token is consumed from each. If
// any bucket is empty, nothing is consumed and no bucket state is mutated.
func (l *Limiter) Check(checks []Check) Decision {
	return l.evaluate(checks, true)
}

// Peek evaluates the same all-or-nothing decision as Check without consuming a
// token from any bucket or creating a missing bucket. It is used for the
// pre-auth IP check.
func (l *Limiter) Peek(checks []Check) Decision {
	return l.evaluate(checks, false)
}

func (l *Limiter) evaluate(checks []Check, consume bool) Decision {
	if len(checks) == 0 {
		return Decision{Allowed: true}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.clock.Now()
	staged := make([]stagedBucket, len(checks))
	for i, check := range checks {
		key := bucketKey{ruleID: check.Rule.ID, identityKey: check.IdentityKey}
		capacity := float64(check.Rule.Capacity)
		var state bucket
		if existing := l.buckets[key]; existing == nil {
			state = bucket{
				tokens:     capacity,
				capacity:   capacity,
				refillRate: check.Rule.RefillRate,
				lastRefill: now,
			}
		} else {
			state = *existing
			refill(&state, now)
			state.capacity = capacity
			if state.tokens > state.capacity {
				state.tokens = state.capacity
			}
			state.refillRate = check.Rule.RefillRate
		}
		staged[i] = stagedBucket{check: check, key: key, state: state}
	}

	for i := range staged {
		if staged[i].state.tokens < 1-1e-9 {
			selected := selectRejectedBucket(staged)
			return Decision{
				Allowed:           false,
				Limit:             selected.check.Rule.Capacity,
				Remaining:         0,
				ResetSeconds:      ceilWholeSeconds(secondsUntilFull(&selected.state)),
				RetryAfterSeconds: ceilWholeSeconds(longestEmptyWait(staged)),
			}
		}
	}

	for i := range staged {
		staged[i].state.tokens -= 1
		if staged[i].state.tokens < 0 {
			staged[i].state.tokens = 0
		}
	}
	if consume {
		for i := range staged {
			state := staged[i].state
			l.buckets[staged[i].key] = &state
		}
	}
	selected := selectAllowedBucket(staged)
	return Decision{
		Allowed:      true,
		Limit:        selected.check.Rule.Capacity,
		Remaining:    floorTokens(selected.state.tokens),
		ResetSeconds: ceilWholeSeconds(secondsUntilFull(&selected.state)),
	}
}

func selectAllowedBucket(staged []stagedBucket) stagedBucket {
	best := 0
	for i := 1; i < len(staged); i++ {
		if betterFillRatio(&staged[i], &staged[best]) {
			best = i
		}
	}
	return staged[best]
}

func selectRejectedBucket(staged []stagedBucket) stagedBucket {
	best := -1
	for i := range staged {
		if staged[i].state.tokens >= 1-1e-9 {
			continue
		}
		if best == -1 || rejectedBucketBetter(&staged[i], &staged[best]) {
			best = i
		}
	}
	if best == -1 {
		// evaluate only calls this when at least one bucket is empty.
		return staged[0]
	}
	return staged[best]
}

func rejectedBucketBetter(a, b *stagedBucket) bool {
	waitA := secondsUntilToken(&a.state)
	waitB := secondsUntilToken(&b.state)
	if waitA != waitB {
		return waitA > waitB
	}
	return betterFillRatio(a, b)
}

func longestEmptyWait(staged []stagedBucket) float64 {
	longest := 0.0
	for i := range staged {
		if staged[i].state.tokens >= 1-1e-9 {
			continue
		}
		if wait := secondsUntilToken(&staged[i].state); wait > longest {
			longest = wait
		}
	}
	return longest
}

func betterFillRatio(a, b *stagedBucket) bool {
	fillA := fillRatio(&a.state)
	fillB := fillRatio(&b.state)
	if fillA != fillB {
		return fillA < fillB
	}
	return a.check.Rule.ID < b.check.Rule.ID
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
