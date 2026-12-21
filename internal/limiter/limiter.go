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

// ErrCorruptBucket indicates that a stored bucket has values the core cannot enforce.
var ErrCorruptBucket = errors.New("limiter: corrupt bucket")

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
	ScopeLocal  Scope = "local"
	ScopeGlobal Scope = "global"
)

// RuleMode controls whether a rule is disabled, simulated without rejecting,
// or enforced.
type RuleMode string

const (
	RuleModeOff     RuleMode = "off"
	RuleModeShadow  RuleMode = "shadow"
	RuleModeEnforce RuleMode = "enforce"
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
	Mode         RuleMode
	Endpoints    []EndpointMatcher
}

// EffectiveMode returns the rule's mode, treating an unset mode as enforce so
// configs written before modes existed keep their behavior.
func (r Rule) EffectiveMode() RuleMode {
	if r.Mode == "" {
		return RuleModeEnforce
	}
	return r.Mode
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

// Validate checks that a rule has enforceable bucket parameters.
func (r Rule) Validate() error {
	scope := r.Scope
	if scope == "" {
		scope = ScopeLocal
	}
	switch scope {
	case ScopeLocal, ScopeGlobal:
	default:
		return fmt.Errorf("scope %q must be one of %q or %q", r.Scope, ScopeLocal, ScopeGlobal)
	}
	switch r.EffectiveMode() {
	case RuleModeOff, RuleModeShadow, RuleModeEnforce:
	default:
		return fmt.Errorf("mode %q must be one of %q, %q, or %q", r.Mode, RuleModeOff, RuleModeShadow, RuleModeEnforce)
	}
	if r.Capacity <= 0 {
		return fmt.Errorf("capacity must be positive, got %d", r.Capacity)
	}
	if math.IsNaN(r.RefillRate) || math.IsInf(r.RefillRate, 0) || r.RefillRate <= 0 {
		return fmt.Errorf("refill_rate must be a positive number, got %v", r.RefillRate)
	}
	return nil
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

// Decision is the externally observable outcome of a limiter check, plus the
// selected rule/identity pair for internal observability. The selected values
// are never written to client responses.
type Decision struct {
	Allowed             bool
	Limit               int
	Remaining           int
	ResetSeconds        int
	RetryAfterSeconds   int
	SelectedRuleID      string
	SelectedIdentityKey string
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

// Limiter is the pure in-memory token-bucket core. It has no I/O and takes
// all time from the injected clock.
type Limiter struct {
	clock   clock.Clock
	mu      sync.Mutex
	buckets map[bucketKey]*bucket
	order   *list.List // front is most recently used; values are bucketKey
	nodes   map[bucketKey]*list.Element
	evicted uint64
}

func New(clock clock.Clock) *Limiter {
	return &Limiter{
		clock:   clock,
		buckets: make(map[bucketKey]*bucket),
		order:   list.New(),
		nodes:   make(map[bucketKey]*list.Element),
	}
}

// Stats returns the current active-bucket and eviction counts.
func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Stats{ActiveBuckets: len(l.buckets), Evictions: l.evicted}
}

// PruneRules drops every bucket whose rule ID is not in keep. It is used when
// a config reload turns a rule off or removes it, since an off rule has no
// buckets.
func (l *Limiter) PruneRules(keep map[string]struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key := range l.buckets {
		if _, ok := keep[key.ruleID]; ok {
			continue
		}
		delete(l.buckets, key)
		if node := l.nodes[key]; node != nil {
			l.order.Remove(node)
			delete(l.nodes, key)
		}
	}
}

// FillRatio returns the current fill ratio of an existing bucket after lazy
// refill at the current clock time. The second result is false when no bucket
// exists for ruleID and identityKey. It does not mutate the stored bucket.
func (l *Limiter) FillRatio(ruleID, identityKey string) (float64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	existing := l.buckets[bucketKey{ruleID: ruleID, identityKey: identityKey}]
	if existing == nil {
		return 0, false
	}
	if err := validateBucket(*existing); err != nil {
		return 0, false
	}
	state := *existing
	refill(&state, l.clock.Now())
	ratio := fillRatio(&state)
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	return ratio, true
}

// UpdateRefillRates applies new refill rates to existing buckets at now. A
// bucket refills at its previous rate up to now and then switches to the rate
// returned by rateFor for its identity key, without changing its token count.
// Buckets whose rate is unchanged are left untouched.
func (l *Limiter) UpdateRefillRates(now time.Time, rateFor map[string]func(identityKey string) float64) {
	if len(rateFor) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, state := range l.buckets {
		lookup := rateFor[key.ruleID]
		if lookup == nil {
			continue
		}
		newRate := lookup(key.identityKey)
		if math.IsNaN(newRate) || math.IsInf(newRate, 0) || newRate <= 0 || newRate == state.refillRate {
			continue
		}
		if err := validateBucket(*state); err != nil {
			continue
		}
		refill(state, now)
		state.refillRate = newRate
	}
}

// Check applies one all-or-nothing check across every supplied rule/identity
// key pair. If every bucket has a token, one token is consumed from each. If
// any bucket is empty, nothing is consumed and no bucket state is mutated.
// bucketCap bounds the bucket table; a non-positive cap uses DefaultBucketCap.
func (l *Limiter) Check(checks []Check, bucketCap int) (Decision, error) {
	return l.evaluate(checks, true, bucketCap)
}

// Peek evaluates the same all-or-nothing decision as Check without consuming a
// token from any bucket or creating a missing bucket. It is used for the
// pre-auth IP check. bucketCap bounds the bucket table; a non-positive cap uses
// DefaultBucketCap.
func (l *Limiter) Peek(checks []Check, bucketCap int) (Decision, error) {
	return l.evaluate(checks, false, bucketCap)
}

func (l *Limiter) evaluate(checks []Check, consume bool, bucketCap int) (Decision, error) {
	active := make([]Check, 0, len(checks))
	for _, check := range checks {
		mode := check.Rule.EffectiveMode()
		if mode == RuleModeOff {
			// An off rule has no buckets and makes no decisions.
			continue
		}
		if mode != RuleModeShadow && mode != RuleModeEnforce {
			return Decision{}, fmt.Errorf("%w: rule %q: mode %q must be one of %q, %q, or %q",
				ErrInvalidCheck, check.Rule.ID, check.Rule.Mode, RuleModeOff, RuleModeShadow, RuleModeEnforce)
		}
		active = append(active, check)
	}
	if len(active) == 0 {
		return Decision{Allowed: true}, nil
	}
	checks = active
	if err := validateChecks(checks); err != nil {
		return Decision{}, err
	}
	if bucketCap <= 0 {
		bucketCap = DefaultBucketCap
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.trimToCapLocked(bucketCap)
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
			if err := validateBucket(state); err != nil {
				return Decision{}, err
			}
			refill(&state, now)
			state.capacity = capacity
			if state.tokens > state.capacity {
				state.tokens = state.capacity
			}
			state.refillRate = check.Rule.RefillRate
			// Recency tracks any access, including Peek and rejected checks,
			// so cardinality protection follows recently seen keys.
			l.touchLocked(key)
		}
		staged[i] = stagedBucket{check: check, key: key, state: state}
	}

	for i := range staged {
		if staged[i].state.tokens < 1-1e-9 {
			selected := selectRejectedBucket(staged)
			return Decision{
				Allowed:             false,
				Limit:               selected.check.Rule.Capacity,
				Remaining:           0,
				ResetSeconds:        ceilWholeSeconds(secondsUntilFull(&selected.state)),
				RetryAfterSeconds:   ceilWholeSeconds(longestEmptyWait(staged)),
				SelectedRuleID:      selected.check.Rule.ID,
				SelectedIdentityKey: selected.check.IdentityKey,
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
				l.insertLocked(staged[i].key, &state, bucketCap)
			}
		}
	}
	selected := selectAllowedBucket(staged)
	return Decision{
		Allowed:             true,
		Limit:               selected.check.Rule.Capacity,
		Remaining:           floorTokens(selected.state.tokens),
		ResetSeconds:        ceilWholeSeconds(secondsUntilFull(&selected.state)),
		SelectedRuleID:      selected.check.Rule.ID,
		SelectedIdentityKey: selected.check.IdentityKey,
	}, nil
}

func validateChecks(checks []Check) error {
	for _, check := range checks {
		if err := check.Rule.Validate(); err != nil {
			return fmt.Errorf("%w: rule %q: %v", ErrInvalidCheck, check.Rule.ID, err)
		}
	}
	return nil
}

func validateBucket(state bucket) error {
	if math.IsNaN(state.tokens) || math.IsInf(state.tokens, 0) || state.tokens < 0 {
		return fmt.Errorf("%w: tokens=%v", ErrCorruptBucket, state.tokens)
	}
	if math.IsNaN(state.capacity) || math.IsInf(state.capacity, 0) || state.capacity <= 0 {
		return fmt.Errorf("%w: capacity=%v", ErrCorruptBucket, state.capacity)
	}
	if math.IsNaN(state.refillRate) || math.IsInf(state.refillRate, 0) || state.refillRate <= 0 {
		return fmt.Errorf("%w: refill rate=%v", ErrCorruptBucket, state.refillRate)
	}
	return nil
}

func (l *Limiter) touchLocked(key bucketKey) {
	if node := l.nodes[key]; node != nil {
		l.order.MoveToFront(node)
	}
}

func (l *Limiter) trimToCapLocked(cap int) {
	for len(l.buckets) > cap {
		l.evictOldestLocked()
	}
}

func (l *Limiter) insertLocked(key bucketKey, state *bucket, cap int) {
	if cap < 1 {
		cap = DefaultBucketCap
	}
	for len(l.buckets) >= cap {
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
