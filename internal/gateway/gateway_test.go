package gateway_test

import (
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/gateway"
	"net/http"
	"net/http/httptest"
)

// Assembled system seam: tests enter through the gateway HTTP handler with a
// controllable clock, a reloadable YAML config source, and a stub upstream
// handler. No test sleeps.
type testSystem struct {
	t        *testing.T
	clock    *fakeClock
	source   *memorySource
	gateway  *gateway.Gateway
	handler  http.Handler
	upstream int
}

func newTestSystem(t *testing.T, yamlConfig string, trustedProxies ...string) *testSystem {
	t.Helper()
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
	src := &memorySource{contents: []byte(yamlConfig)}
	gw := gateway.New(gateway.Options{
		Clock:        clk,
		ConfigSource: src.Read,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	sys := &testSystem{t: t, clock: clk, source: src, gateway: gw}
	sys.handler = gw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sys.upstream++
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream"))
	}))
	return sys
}

func (s *testSystem) request(method, target, remoteAddr string, headers map[string]string) *httptest.ResponseRecorder {
	s.t.Helper()
	req := httptest.NewRequest(method, target, nil)
	req.RemoteAddr = remoteAddr
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, req)
	return rec
}

func (s *testSystem) requestFrom(ip, target string) *httptest.ResponseRecorder {
	s.t.Helper()
	return s.request(http.MethodGet, target, ip+":12345", nil)
}

func (s *testSystem) reload(yamlConfig string) {
	s.t.Helper()
	s.source.set(yamlConfig)
	s.advance(2 * time.Second)
}

func (s *testSystem) advance(d time.Duration) {
	s.t.Helper()
	s.clock.Advance(d)
	s.gateway.PollIfDue()
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(now time.Time) *fakeClock {
	return &fakeClock{now: now}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type memorySource struct {
	mu       sync.Mutex
	contents []byte
}

func (s *memorySource) Read() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.contents...), nil
}

func (s *memorySource) set(contents string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contents = []byte(contents)
}

const singleRuleConfig = `
rules:
  - id: login-burst
    identity: ip
    capacity: 2
    refill_rate: 1
    scope: local
    endpoints:
      - exact: /login
`

func TestAllowedRequestPassesThroughWithRateLimitHeaders(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)

	rec := sys.requestFrom("203.0.113.7", "/login?next=/home")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "upstream" {
		t.Fatalf("body = %q, want upstream", rec.Body.String())
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("RateLimit-Limit = %q, want 2", got)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("RateLimit-Remaining = %q, want 1", got)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "1" {
		t.Errorf("RateLimit-Reset = %q, want 1", got)
	}
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Errorf("Retry-After = %q, want empty on allowed response", got)
	}
}

func TestRejectedRequestReturns429WithoutConsumingTokens(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)
	for i := 0; i < 2; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}

	rec := sys.requestFrom("203.0.113.7", "/login")

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got, want := rec.Body.String(), `{"error":"rate_limited","retry_after":1}`; got != want {
		t.Errorf("body = %q, want %q", got, want)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("RateLimit-Limit = %q, want 2", got)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("RateLimit-Remaining = %q, want 0", got)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "2" {
		t.Errorf("RateLimit-Reset = %q, want 2", got)
	}

	// Retrying immediately must not extend the lockout or consume anything.
	again := sys.requestFrom("203.0.113.7", "/login")
	if again.Code != http.StatusTooManyRequests {
		t.Fatalf("immediate retry status = %d, want 429", again.Code)
	}
	if got := again.Header().Get("Retry-After"); got != "1" {
		t.Errorf("immediate retry Retry-After = %q, want 1", got)
	}
	sys.advance(time.Second)
	rec = sys.requestFrom("203.0.113.7", "/login")
	if rec.Code != http.StatusOK {
		t.Fatalf("after refill status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}

func TestConfigPolledEveryTwoSecondsAndSwapsAtomically(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)
	sys.source.set(`
rules:
  - id: signup-burst
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
    endpoints:
      - exact: /signup
`)

	// Just before the 2-second mark, the old config is still active.
	sys.advance(1999 * time.Millisecond)
	old := sys.requestFrom("203.0.113.7", "/login")
	if old.Code != http.StatusOK || old.Header().Get("RateLimit-Limit") != "2" {
		t.Fatalf("before poll: status=%d limit=%q, want 200 limit=2", old.Code, old.Header().Get("RateLimit-Limit"))
	}

	// Crossing the 2-second mark polls and swaps without restarting the gateway.
	sys.advance(1 * time.Millisecond)
	removed := sys.requestFrom("203.0.113.7", "/login")
	if removed.Code != http.StatusOK || removed.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("after poll /login: status=%d limit=%q, want 200 with no headers", removed.Code, removed.Header().Get("RateLimit-Limit"))
	}
	added := sys.requestFrom("203.0.113.7", "/signup")
	if added.Code != http.StatusOK || added.Header().Get("RateLimit-Limit") != "1" {
		t.Fatalf("after poll /signup: status=%d limit=%q, want 200 limit=1", added.Code, added.Header().Get("RateLimit-Limit"))
	}
}

func TestConfigReloadSwapsAtomicallyAndInvalidReloadKeepsLastGood(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)

	sys.reload(`
rules:
  - id: signup-burst
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
    endpoints:
      - exact: /signup
`)
	login := sys.requestFrom("203.0.113.7", "/login")
	if login.Code != http.StatusOK {
		t.Fatalf("/login status = %d, want 200", login.Code)
	}
	if got := login.Header().Get("RateLimit-Limit"); got != "" {
		t.Errorf("reloaded config no longer applies to /login, got RateLimit-Limit=%q", got)
	}

	first := sys.requestFrom("203.0.113.7", "/signup")
	if first.Code != http.StatusOK || first.Header().Get("RateLimit-Limit") != "1" {
		t.Fatalf("first /signup = %d limit=%q, want 200 limit=1", first.Code, first.Header().Get("RateLimit-Limit"))
	}
	second := sys.requestFrom("203.0.113.7", "/signup")
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second /signup status = %d, want 429", second.Code)
	}

	sys.reload("rules:\n  - id: broken\n    capacity: -5\n")
	stillLimited := sys.requestFrom("203.0.113.8", "/signup")
	if stillLimited.Code != http.StatusOK || stillLimited.Header().Get("RateLimit-Limit") != "1" {
		t.Fatalf("invalid reload must keep last good config: status=%d limit=%q", stillLimited.Code, stillLimited.Header().Get("RateLimit-Limit"))
	}
	other := sys.requestFrom("203.0.113.8", "/other")
	if other.Code != http.StatusOK || other.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("unmatched path must pass with no rate-limit headers, got status=%d limit=%q", other.Code, other.Header().Get("RateLimit-Limit"))
	}
}

func TestInvalidStartupConfigLeavesGatewayRunningWithNoRules(t *testing.T) {
	sys := newTestSystem(t, "rules:\n  - id: bad\n    identity: ip\n    capacity: 0\n")

	rec := sys.requestFrom("203.0.113.7", "/login")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 fail-open", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "" {
		t.Errorf("RateLimit-Limit = %q, want empty", got)
	}
}

func TestRoundingUsesWholeSecondCeilingAndLazyRefill(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: slow
    identity: ip
    capacity: 3
    refill_rate: 0.5
    scope: local
`)
	first := sys.requestFrom("203.0.113.7", "/anything")
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200", first.Code)
	}
	if got := first.Header().Get("RateLimit-Remaining"); got != "2" {
		t.Errorf("Remaining = %q, want 2", got)
	}
	if got := first.Header().Get("RateLimit-Reset"); got != "2" {
		t.Errorf("Reset = %q, want 2", got)
	}

	// 1.5s of lazy refill adds 0.75 tokens. After consuming one, 1.75 remain:
	// Remaining floors to 1, and time to full is 2.5s, ceiled to 3.
	sys.advance(1500 * time.Millisecond)
	second := sys.requestFrom("203.0.113.7", "/anything")
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", second.Code)
	}
	if got := second.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("Remaining = %q, want 1", got)
	}
	if got := second.Header().Get("RateLimit-Reset"); got != "3" {
		t.Errorf("Reset = %q, want 3", got)
	}

	// Consume the remaining 1.75 tokens (third request allowed, fourth rejected).
	if rec := sys.requestFrom("203.0.113.7", "/anything"); rec.Code != http.StatusOK {
		t.Fatalf("third status = %d, want 200", rec.Code)
	}
	sys.advance(1 * time.Second) // +0.5 tokens -> 1.25 tokens
	if rec := sys.requestFrom("203.0.113.7", "/anything"); rec.Code != http.StatusOK {
		t.Fatalf("fourth status = %d, want 200", rec.Code)
	}
	// tokens now 0.25. Time to 1 token = 1.5s, ceiled to 2. Time to full = 5.5s, ceiled to 6.
	rejected := sys.requestFrom("203.0.113.7", "/anything")
	if rejected.Code != http.StatusTooManyRequests {
		t.Fatalf("fifth status = %d, want 429", rejected.Code)
	}
	if got := rejected.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want 2", got)
	}
	if got := rejected.Header().Get("RateLimit-Reset"); got != "6" {
		t.Errorf("Reset = %q, want 6", got)
	}
	if got := rejected.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("Remaining = %q, want 0", got)
	}
}

func TestRefillIsCappedAtCapacityAndBackwardClockAddsNothing(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)
	sys.requestFrom("203.0.113.7", "/login")
	sys.requestFrom("203.0.113.7", "/login")
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected bucket drained, got %d", rec.Code)
	}

	// Huge idle period: refill is capped at capacity, not above it.
	sys.advance(time.Hour)
	allowed := sys.requestFrom("203.0.113.7", "/login")
	if allowed.Code != http.StatusOK {
		t.Fatalf("after idle status = %d, want 200", allowed.Code)
	}
	if got := allowed.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("Remaining = %q, want 1 (capacity 2 minus consumed token)", got)
	}
	if got := allowed.Header().Get("RateLimit-Reset"); got != "1" {
		t.Errorf("Reset = %q, want 1", got)
	}

	// Drain again, then jump the clock backwards: elapsed time is zero.
	sys.requestFrom("203.0.113.7", "/login")
	sys.advance(-10 * time.Second)
	backward := sys.requestFrom("203.0.113.7", "/login")
	if backward.Code != http.StatusTooManyRequests {
		t.Fatalf("backward clock jump status = %d, want 429", backward.Code)
	}
	if got := backward.Header().Get("Retry-After"); got != "1" {
		t.Errorf("backward clock Retry-After = %q, want 1", got)
	}
	// 10s to get back to the previous high-water mark, then 1s of real refill.
	sys.advance(9 * time.Second)
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("still before high-water mark status = %d, want 429", rec.Code)
	}
	sys.advance(2 * time.Second)
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("after clock catches up + 1s status = %d, want 200", rec.Code)
	}
}

func TestIPIdentityIndependentPerSourceAndXFFIgnoredFromUntrustedPeer(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)

	// Each source IP gets its own bucket.
	for i := 0; i < 2; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
			t.Fatalf("source A request %d = %d", i, rec.Code)
		}
	}
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("source A should be exhausted")
	}
	if rec := sys.requestFrom("203.0.113.8", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("source B must have its own bucket, got %d", rec.Code)
	}

	// XFF from an untrusted immediate peer is ignored, even if it changes every time.
	for i, xff := range []string{"198.51.100.1", "198.51.100.2", "198.51.100.3"} {
		headers := map[string]string{"X-Forwarded-For": xff}
		rec := sys.request(http.MethodGet, "/login", "203.0.113.9:1234", headers)
		want := http.StatusOK
		if i == 2 {
			want = http.StatusTooManyRequests
		}
		if rec.Code != want {
			t.Fatalf("untrusted XFF request %d status = %d, want %d", i, rec.Code, want)
		}
	}
}

func TestXFFHonoredOnlyFromTrustedProxies(t *testing.T) {
	cfg := "trusted_proxies:\n  - 10.0.0.0/8\n" + singleRuleConfig
	sys := newTestSystem(t, cfg)

	// Trusted peer: two different forwarded clients have separate buckets.
	for i := 0; i < 2; i++ {
		rec := sys.request(http.MethodGet, "/login", "10.0.0.5:1234", map[string]string{"X-Forwarded-For": "198.51.100.1"})
		if rec.Code != http.StatusOK {
			t.Fatalf("trusted client A request %d = %d", i, rec.Code)
		}
	}
	if rec := sys.request(http.MethodGet, "/login", "10.0.0.5:1234", map[string]string{"X-Forwarded-For": "198.51.100.1"}); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("trusted client A should be exhausted")
	}
	if rec := sys.request(http.MethodGet, "/login", "10.0.0.5:1234", map[string]string{"X-Forwarded-For": "198.51.100.2"}); rec.Code != http.StatusOK {
		t.Fatalf("trusted client B must have its own bucket, got %d", rec.Code)
	}

	// Chain: immediate peer is trusted, rightmost proxy is trusted, client is leftmost.
	for i := 0; i < 2; i++ {
		rec := sys.request(http.MethodGet, "/login", "10.0.0.5:1234", map[string]string{"X-Forwarded-For": "198.51.100.3, 10.0.0.6"})
		if rec.Code != http.StatusOK {
			t.Fatalf("chained client request %d = %d", i, rec.Code)
		}
	}

	// Untrusted peer ignores XFF even when header is set.
	for i := 0; i < 2; i++ {
		rec := sys.request(http.MethodGet, "/login", "203.0.113.50:1234", map[string]string{"X-Forwarded-For": "198.51.100.4"})
		if rec.Code != http.StatusOK {
			t.Fatalf("untrusted peer request %d = %d", i, rec.Code)
		}
	}
	if rec := sys.request(http.MethodGet, "/login", "203.0.113.50:1234", map[string]string{"X-Forwarded-For": "198.51.100.5"}); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("untrusted peer changes XFF must not create a new bucket")
	}
}

func TestIPv6KeyedBySlash64(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)

	for i := 0; i < 2; i++ {
		rec := sys.requestFrom("[2001:db8:1:2::1]", "/login")
		if rec.Code != http.StatusOK {
			t.Fatalf("address 1 request %d = %d", i, rec.Code)
		}
	}
	samePrefix := sys.requestFrom("[2001:db8:1:2:abcd::9]", "/login")
	if samePrefix.Code != http.StatusTooManyRequests {
		t.Fatalf("address in same /64 status = %d, want 429", samePrefix.Code)
	}
	otherPrefix := sys.requestFrom("[2001:db8:1:3::1]", "/login")
	if otherPrefix.Code != http.StatusOK {
		t.Fatalf("address in different /64 status = %d, want 200", otherPrefix.Code)
	}
}

func TestRejectedMultiRuleRequestConsumesNoTokensFromOtherBuckets(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: tight
    identity: ip
    capacity: 1
    refill_rate: 1000
    scope: local
  - id: loose
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
`)

	if rec := sys.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200", rec.Code)
	}
	// tight is empty; loose still has one token. The rejection must not consume it.
	if rec := sys.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429", rec.Code)
	}

	// 1ms refills tight (fast) but not loose (slow). If the rejected request had
	// consumed loose's last token, this request would be rejected by loose.
	sys.advance(time.Millisecond)
	rec := sys.requestFrom("203.0.113.7", "/resource")
	if rec.Code != http.StatusOK {
		t.Fatalf("loose bucket token was consumed by a rejected request: status = %d", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("Remaining = %q, want 0", got)
	}
}

func TestEndpointMatchersUseNormalizedPathWithoutQuery(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: scoped
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
    endpoints:
      - exact: /login
      - prefix: /api
`)

	unmatched := []string{"/other", "/login/extra", "/apix"}
	for _, target := range unmatched {
		for i := 0; i < 2; i++ {
			rec := sys.requestFrom("203.0.113.7", target)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200", target, rec.Code)
			}
			if got := rec.Header().Get("RateLimit-Limit"); got != "" {
				t.Errorf("%s RateLimit-Limit = %q, want empty", target, got)
			}
		}
	}

	// A query string is excluded and the path is normalized before matching.
	normalized := sys.requestFrom("203.0.113.7", "//api//v1/../users?x=1")
	if normalized.Code != http.StatusOK {
		t.Fatalf("normalized /api/users status = %d, want 200", normalized.Code)
	}
	if got := normalized.Header().Get("RateLimit-Limit"); got != "1" {
		t.Errorf("normalized path RateLimit-Limit = %q, want 1", got)
	}
	if rec := sys.requestFrom("203.0.113.7", "/api/users?x=2"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("exhausted /api/users status = %d, want 429", rec.Code)
	}

	// Exact matcher also ignores the query string.
	login := sys.requestFrom("203.0.113.8", "/login?next=/api")
	if login.Header().Get("RateLimit-Limit") != "1" {
		t.Errorf("query must not prevent exact match; limit=%q", login.Header().Get("RateLimit-Limit"))
	}
	if rec := sys.requestFrom("203.0.113.8", "/login"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("exact matcher should share bucket across queries, got %d", rec.Code)
	}
}
