package limiter

import (
	"container/list"
	"errors"
	"fmt"
	"math"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/clock"
)

// ErrInvalidCheck indicates that a rule passed to the limiter has parameters
// the core cannot enforce.
var ErrInvalidCheck = errors.New("limiter: invalid check")

// ErrCorruptState indicates that a stored bucket is in an unenforceable state.
var ErrCorruptState = errors.New("limiter: corrupt bucket state")

// DefaultBucketCap is the default maximum number of buckets held per instance.
const DefaultBucketCap = 100_000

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

// Stats is a snapshot of the limiter's bucket-table health.
type Stats struct {
	ActiveBuckets int
	Evictions     uint64
}

// Option configures a Limiter.
type Option func(*Limiter)

// WithBucketCap bounds the bucket table, evicting the least-recently-used
// bucket when a new bucket would exceed the cap. A non-positive cap keeps the
// default.
func WithBucketCap(cap int) Option {
	return func(l *Limiter) {
		if cap > 0 {
			l.cap = cap
		}
	}
}

// Limiter is the pure in-memory token-bucket core. It has no I/O and takes
// all time from the injected clock.
type Limiter struct {
	clock   clock.Clock
	mu      sync.Mutex
	cap     int
	buckets map[bucketKey]*bucket
	order   *list.List // front is most recently used; values are bucketKey
	nodes   map[bucketKey]*list.Element
	evicted uint64
}

func New(clock clock.Clock, opts ...Option) *Limiter {
	l := &Limiter{
		clock:   clock,
		cap:     DefaultBucketCap,
		buckets: make(map[bucketKey]*bucket),
		order:   list.New(),
		nodes:   make(map[bucketKey]*list.Element),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// Stats returns the current active-bucket and eviction counts.
func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Stats{ActiveBuckets: len(l.buckets), Evictions: l.evicted}
}

// SetBucketCap changes the bucket-table cap, evicting least-recently-used
// buckets immediately if the table is now over the cap.
func (l *Limiter) SetBucketCap(cap int) {
	if cap <= 0 {
		cap = DefaultBucketCap
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cap = cap
	for len(l.buckets) > l.cap {
		l.evictOldestLocked()
	}
}

// Check applies one all-or-nothing check across every supplied rule/identity
// key pair. If every bucket has a token, one token is consumed from each. If
// any bucket is empty, nothing is consumed and no bucket state is mutated.
func (l *Limiter) Check(checks []Check) (Decision, error) {
	return l.evaluate(checks, true)
}

// Peek evaluates the same all-or-nothing decision as Check without consuming a
// token from any bucket or creating a missing bucket. It is used for the
// pre-auth IP check.
func (l *Limiter) Peek(checks []Check) (Decision, error) {
	return l.evaluate(checks, false)
}

func (l *Limiter) evaluate(checks []Check, consume bool) (Decision, error) {
	if len(checks) == 0 {
		return Decision{Allowed: true}, nil
	}
	if err := validateChecks(checks); err != nil {
		return Decision{}, err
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
			if err := validateBucketState(state); err != nil {
				return Decision{}, err
			}
			refill(&state, now)
			state.capacity = capacity
			if state.tokens > state.capacity {
				state.tokens = state.capacity
			}
			state.refillRate = check.Rule.RefillRate
			l.touchLocked(key)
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
			}, nil
		}
	}

	for i := range staged {
		staged[i].state.tokens -= 1
		if staged[i].state.tokens < 0 {
			staged[i].state.tokens = 0
		}
	}
	if consume {
		// Existing buckets are updated before new ones are inserted, so an
		// insertion that evicts an existing staged bucket cannot be confused
		// with a missing bucket later in this loop.
		for i := range staged {
			if _, exists := l.buckets[staged[i].key]; exists {
				state := staged[i].state
				l.buckets[staged[i].key] = &state
				l.touchLocked(staged[i].key)
			}
		}
		for i := range staged {
			if _, exists := l.buckets[staged[i].key]; !exists {
				state := staged[i].state
				l.insertLocked(staged[i].key, &state)
			}
		}
	}
	selected := selectAllowedBucket(staged)
	return Decision{
		Allowed:      true,
		Limit:        selected.check.Rule.Capacity,
		Remaining:    floorTokens(selected.state.tokens),
		ResetSeconds: ceilWholeSeconds(secondsUntilFull(&selected.state)),
	}, nil
}

func validateChecks(checks []Check) error {
	for _, check := range checks {
		if check.Rule.Capacity <= 0 {
			return fmt.Errorf("%w: rule %q capacity must be positive, got %d", ErrInvalidCheck, check.Rule.ID, check.Rule.Capacity)
		}
		if math.IsNaN(check.Rule.RefillRate) || math.IsInf(check.Rule.RefillRate, 0) || check.Rule.RefillRate <= 0 {
			return fmt.Errorf("%w: rule %q refill rate must be positive and finite, got %v", ErrInvalidCheck, check.Rule.ID, check.Rule.RefillRate)
		}
	}
	return nil
}

func validateBucketState(state bucket) error {
	if math.IsNaN(state.tokens) || math.IsInf(state.tokens, 0) || state.tokens < 0 {
		return fmt.Errorf("%w: tokens=%v", ErrCorruptState, state.tokens)
	}
	if math.IsNaN(state.capacity) || math.IsInf(state.capacity, 0) || state.capacity <= 0 {
		return fmt.Errorf("%w: capacity=%v", ErrCorruptState, state.capacity)
	}
	if math.IsNaN(state.refillRate) || math.IsInf(state.refillRate, 0) || state.refillRate <= 0 {
		return fmt.Errorf("%w: refill rate=%v", ErrCorruptState, state.refillRate)
	}
	return nil
}

func (l *Limiter) touchLocked(key bucketKey) {
	if node := l.nodes[key]; node != nil {
		l.order.MoveToFront(node)
	}
}

func (l *Limiter) insertLocked(key bucketKey, state *bucket) {
	for len(l.buckets) >= l.cap {
		l.evictOldestLocked()
	}
	l.buckets[key] = state
	l.nodes[key] = l.order.PushFront(key)
}

func (l *Limiter) evictOldestLocked() {
	oldest := l.order.Back()
	if oldest == nil {
		return
	}
	key := oldest.Value.(bucketKey)
	l.order.Remove(oldest)
	delete(l.nodes, key)
	delete(l.buckets, key)
	l.evicted++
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
