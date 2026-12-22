package gateway_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/gateway"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
	"github.com/MikelGV/Rate-Limit/internal/limiter"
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
	upstream atomic.Int64
}

func newTestSystem(t *testing.T, yamlConfig string, trustedProxies ...string) *testSystem {
	t.Helper()
	return newTestSystemWithValidator(t, yamlConfig, nil)
}

func newTestSystemWithValidator(t *testing.T, yamlConfig string, validator gateway.Validator) *testSystem {
	t.Helper()
	return newTestSystemWithOptions(t, yamlConfig, gateway.Options{Validator: validator})
}

func newTestSystemWithOptions(t *testing.T, yamlConfig string, opts gateway.Options) *testSystem {
	t.Helper()
	return newTestSystemWithSource(t, &memorySource{contents: []byte(yamlConfig)}, opts)
}

func newTestSystemWithSource(t *testing.T, src *memorySource, opts gateway.Options) *testSystem {
	t.Helper()
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
	opts.Clock = clk
	opts.ConfigSource = src.Read
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	gw := gateway.New(opts)
	sys := &testSystem{t: t, clock: clk, source: src, gateway: gw}
	sys.handler = gw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sys.upstream.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream"))
	}))
	return sys
}

// failingLimiter is a gateway seam that can inject a limiter internal error.
type failingLimiter struct {
	peekErr  error
	checkErr error
}

func (f failingLimiter) Check([]limiter.Check, int) (limiter.Decision, error) {
	if f.checkErr != nil {
		return limiter.Decision{}, f.checkErr
	}
	return limiter.Decision{Allowed: true}, nil
}

func (f failingLimiter) Peek([]limiter.Check, int) (limiter.Decision, error) {
	if f.peekErr != nil {
		return limiter.Decision{}, f.peekErr
	}
	return limiter.Decision{Allowed: true}, nil
}

func (failingLimiter) Stats() limiter.Stats { return limiter.Stats{} }

type recordingValidator struct {
	mu          sync.Mutex
	calls       int
	credentials gateway.Credentials
	err         error
}

func (v *recordingValidator) Validate(*http.Request) (gateway.Credentials, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls++
	return v.credentials, v.err
}

func (v *recordingValidator) callCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls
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
	readErr  error
}

func (s *memorySource) Read() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readErr != nil {
		return nil, s.readErr
	}
	return append([]byte(nil), s.contents...), nil
}

func (s *memorySource) set(contents string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contents = []byte(contents)
	s.readErr = nil
}

func (s *memorySource) setReadError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readErr = err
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

func TestBucketCapEvictionThroughGatewayAndRecreatedBucketStartsFull(t *testing.T) {
	sys := newTestSystem(t, `
bucket_cap: 2
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
`)

	// Drain A so an evicted bucket can be distinguished from a stale one.
	for i := 0; i < 2; i++ {
		if rec := sys.requestFrom("203.0.113.1", "/resource"); rec.Code != http.StatusOK {
			t.Fatalf("drain A request %d = %d, want 200", i+1, rec.Code)
		}
	}
	if rec := sys.requestFrom("203.0.113.2", "/resource"); rec.Code != http.StatusOK {
		t.Fatalf("request B = %d, want 200", rec.Code)
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 2 || got.Evictions != 0 {
		t.Fatalf("stats after A and B = %+v, want active=2 evictions=0", got)
	}

	// C is new at the cap, so A (least recently used) is evicted.
	if rec := sys.requestFrom("203.0.113.3", "/resource"); rec.Code != http.StatusOK {
		t.Fatalf("request C = %d, want 200", rec.Code)
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 2 || got.Evictions != 1 {
		t.Fatalf("stats after C = %+v, want active=2 evictions=1", got)
	}

	// Recreating A starts full: it is admitted with capacity-1 remaining
	// instead of rejected from the drained bucket.
	recreated := sys.requestFrom("203.0.113.1", "/resource")
	if recreated.Code != http.StatusOK {
		t.Fatalf("recreated A status = %d, want 200", recreated.Code)
	}
	if got := recreated.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("recreated A RateLimit-Remaining = %q, want 1", got)
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 2 || got.Evictions != 2 {
		t.Fatalf("stats after recreating A = %+v, want active=2 evictions=2", got)
	}
}

func TestValidConfigReloadAppliesBucketCap(t *testing.T) {
	const config = `
bucket_cap: 3
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
`
	sys := newTestSystem(t, config)
	for _, ip := range []string{"203.0.113.1", "203.0.113.2", "203.0.113.3"} {
		if rec := sys.requestFrom(ip, "/resource"); rec.Code != http.StatusOK {
			t.Fatalf("request from %s = %d, want 200", ip, rec.Code)
		}
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 3 || got.Evictions != 0 {
		t.Fatalf("stats before reload = %+v, want active=3 evictions=0", got)
	}

	sys.reload(`
bucket_cap: 2
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
`)

	// The reloaded cap is read from the same snapshot as the rules on the next
	// check: the least-recently-used bucket (203.0.113.1) is trimmed away.
	c := sys.requestFrom("203.0.113.3", "/resource")
	if c.Code != http.StatusOK {
		t.Fatalf("existing bucket request status = %d, want 200", c.Code)
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 2 || got.Evictions != 1 {
		t.Fatalf("stats after trim = %+v, want active=2 evictions=1", got)
	}

	// The evicted bucket is recreated full.
	recreated := sys.requestFrom("203.0.113.1", "/resource")
	if recreated.Code != http.StatusOK {
		t.Fatalf("recreated bucket status = %d, want 200", recreated.Code)
	}
	if got := recreated.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("recreated bucket Remaining = %q, want 1", got)
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 2 || got.Evictions != 2 {
		t.Fatalf("stats after recreation = %+v, want active=2 evictions=2", got)
	}
}

func TestRestartAndRollingDeployResetBucketsToFull(t *testing.T) {
	// Buckets are in-memory per instance, so a restart or rolling deploy gives
	// the same identity key a fresh, full bucket. For local rules this means
	// the effective limit can approach N times the configured limit while old
	// and new instances serve traffic side by side (DESIGN.md, Storage).
	const config = `
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
`

	t.Run("restart", func(t *testing.T) {
		oldInstance := newTestSystem(t, config)
		for i := 0; i < 2; i++ {
			if rec := oldInstance.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusOK {
				t.Fatalf("old instance request %d = %d, want 200", i+1, rec.Code)
			}
		}
		if rec := oldInstance.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("old instance drained status = %d, want 429", rec.Code)
		}

		restarted := newTestSystem(t, config)
		rec := restarted.requestFrom("203.0.113.7", "/resource")
		if rec.Code != http.StatusOK {
			t.Fatalf("restarted instance status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("RateLimit-Remaining"); got != "1" {
			t.Errorf("restarted instance Remaining = %q, want 1 from a full bucket", got)
		}
	})

	t.Run("rolling deploy", func(t *testing.T) {
		oldInstance := newTestSystem(t, config)
		replacement := newTestSystem(t, config)
		admitted := 0
		for i := 0; i < 2; i++ {
			if rec := oldInstance.requestFrom("203.0.113.7", "/resource"); rec.Code == http.StatusOK {
				admitted++
			} else {
				t.Fatalf("old instance request %d = %d, want 200", i+1, rec.Code)
			}
			if rec := replacement.requestFrom("203.0.113.7", "/resource"); rec.Code == http.StatusOK {
				admitted++
			} else {
				t.Fatalf("replacement instance request %d = %d, want 200", i+1, rec.Code)
			}
		}
		// Both instances enforce the configured capacity independently: the
		// documented consequence is up to N times the limit during overlap.
		if admitted != 4 {
			t.Fatalf("admitted during rolling deploy = %d, want 4 (2 instances x capacity 2)", admitted)
		}
		if rec := oldInstance.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("old instance drained status = %d, want 429", rec.Code)
		}
		if rec := replacement.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("replacement instance drained status = %d, want 429", rec.Code)
		}
	})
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

func TestInvalidReloadIsRejectedWithNoPartialApplication(t *testing.T) {
	var logs bytes.Buffer
	sys := newTestSystemWithOptions(t, singleRuleConfig, gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("initial /login status = %d, want 200", rec.Code)
	}

	// The new config has a valid bucket_cap and a valid first rule, then an
	// invalid second rule. None of it may be applied.
	sys.reload(`
bucket_cap: 1
rules:
  - id: signup-burst
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
    endpoints:
      - exact: /signup
  - id: broken
    identity: ip
    capacity: 0
    refill_rate: 1
    scope: local
`)

	stillLimited := sys.requestFrom("203.0.113.8", "/login")
	if stillLimited.Code != http.StatusOK {
		t.Fatalf("old rule /login status = %d, want 200", stillLimited.Code)
	}
	if got := stillLimited.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("old rule RateLimit-Limit = %q, want 2", got)
	}
	notApplied := sys.requestFrom("203.0.113.8", "/signup")
	if notApplied.Code != http.StatusOK || notApplied.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("valid rule from invalid config was partially applied: status=%d limit=%q", notApplied.Code, notApplied.Header().Get("RateLimit-Limit"))
	}
	another := sys.requestFrom("203.0.113.9", "/login")
	if another.Code != http.StatusOK || another.Header().Get("RateLimit-Limit") != "2" {
		t.Fatalf("third /login status=%d limit=%q, want 200 limit=2", another.Code, another.Header().Get("RateLimit-Limit"))
	}
	if got := sys.gateway.Stats(); got.ActiveBuckets != 3 || got.Evictions != 0 {
		t.Fatalf("invalid bucket_cap was partially applied: stats=%+v, want active=3 evictions=0", got)
	}
	if !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Errorf("invalid reload did not emit an error log: %s", logs.String())
	}
	if !strings.Contains(logs.String(), `"reason":"`+gateway.ConfigReasonInvalid+`"`) {
		t.Errorf("invalid reload log missing reason %q: %s", gateway.ConfigReasonInvalid, logs.String())
	}
}

func TestMissingOrInvalidStartupConfigRunsWithNoRulesAndLogsError(t *testing.T) {
	tests := []struct {
		name       string
		config     string
		readErr    error
		wantReason string
		wantMsg    string
	}{
		{
			name:       "invalid config",
			config:     "rules:\n  - id: bad\n    identity: ip\n    capacity: 0\n",
			wantReason: gateway.ConfigReasonInvalid,
			wantMsg:    "startup config invalid; continuing with no rules",
		},
		{
			name:       "missing config",
			readErr:    errors.New("open config.yaml: no such file or directory"),
			wantReason: gateway.ConfigReasonUnavailable,
			wantMsg:    "startup config unavailable; continuing with no rules",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			src := &memorySource{contents: []byte(tc.config), readErr: tc.readErr}
			sys := newTestSystemWithSource(t, src, gateway.Options{
				Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
			})

			for i := 0; i < 2; i++ {
				rec := sys.requestFrom("203.0.113.7", "/login")
				if rec.Code != http.StatusOK {
					t.Fatalf("request %d status = %d, want 200 fail-open", i+1, rec.Code)
				}
				if rec.Body.String() != "upstream" {
					t.Fatalf("request %d body = %q, want upstream", i+1, rec.Body.String())
				}
				if got := rec.Header().Get("RateLimit-Limit"); got != "" {
					t.Errorf("request %d RateLimit-Limit = %q, want empty", i+1, got)
				}
			}

			output := logs.String()
			if !strings.Contains(output, `"level":"ERROR"`) {
				t.Errorf("missing ERROR log: %s", output)
			}
			if !strings.Contains(output, `"msg":"`+tc.wantMsg+`"`) {
				t.Errorf("log missing message %q: %s", tc.wantMsg, output)
			}
			if !strings.Contains(output, `"reason":"`+tc.wantReason+`"`) {
				t.Errorf("log missing reason %q: %s", tc.wantReason, output)
			}
		})
	}
}

func TestMissingStartupConfigRecoversOnLaterValidReload(t *testing.T) {
	src := &memorySource{readErr: errors.New("config absent")}
	sys := newTestSystemWithSource(t, src, gateway.Options{})
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("missing startup config must leave no rules active")
	}

	src.set(singleRuleConfig)
	sys.advance(2 * time.Second)
	rec := sys.requestFrom("203.0.113.7", "/login")
	if rec.Code != http.StatusOK || rec.Header().Get("RateLimit-Limit") != "2" {
		t.Fatalf("after valid reload: status=%d limit=%q, want 200 limit=2", rec.Code, rec.Header().Get("RateLimit-Limit"))
	}
}

func TestLimiterInternalErrorFailsOpenThroughGateway(t *testing.T) {
	limiterErr := errors.New("limiter exploded")
	tests := []struct {
		name    string
		config  string
		target  string
		headers map[string]string
		limiter gateway.Limiter
	}{
		{
			name:    "pre-auth peek error",
			config:  singleRuleConfig,
			target:  "/login",
			limiter: failingLimiter{peekErr: limiterErr},
		},
		{
			name: "post-auth check error",
			config: `
rules:
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 1
    scope: local
`,
			target:  "/resource",
			headers: map[string]string{"Authorization": "Bearer alice"},
			limiter: failingLimiter{checkErr: limiterErr},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			sys := newTestSystemWithOptions(t, tc.config, gateway.Options{
				Logger:  slog.New(slog.NewJSONHandler(&logs, nil)),
				Limiter: tc.limiter,
			})

			for i := 0; i < 2; i++ {
				rec := sys.request(http.MethodGet, tc.target, "203.0.113.7:12345", tc.headers)
				if rec.Code != http.StatusOK {
					t.Fatalf("request %d status = %d, want 200 fail-open; body=%s", i+1, rec.Code, rec.Body.String())
				}
				if rec.Body.String() != "upstream" {
					t.Fatalf("request %d body = %q, want upstream", i+1, rec.Body.String())
				}
				for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset", "Retry-After"} {
					if got := rec.Header().Get(header); got != "" {
						t.Errorf("request %d %s = %q, want empty on fail-open", i+1, header, got)
					}
				}
			}
			if got := sys.upstream.Load(); got != 2 {
				t.Fatalf("upstream requests = %d, want 2", got)
			}
			if got := sys.gateway.Stats().FailOpenTotal; got != 2 {
				t.Fatalf("FailOpenTotal = %d, want 2", got)
			}
			output := logs.String()
			if !strings.Contains(output, `"msg":"limiter internal error; failing open"`) {
				t.Errorf("missing fail-open error log: %s", output)
			}
			if !strings.Contains(output, `"reason":"`+gateway.FailOpenReasonLimiterError+`"`) {
				t.Errorf("missing fail-open reason in log: %s", output)
			}
		})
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

func TestAuthenticatedRequestWithAPIKeyUsesAllThreeIdentityKeys(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 0.001
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 1
    refill_rate: 0.001
    scope: local
`)
	authenticated := map[string]string{
		"Authorization": "Bearer alice",
		"X-API-Key":     "key-1",
	}

	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", authenticated); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Only the IP bucket refills within a second, so the user and API-key
	// buckets stay empty and can prove each identity key was attached.
	sys.advance(time.Second)
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", authenticated); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("same user and key status = %d, want 429 (user or apikey bucket empty)", rec.Code)
	}

	sys.advance(time.Second)
	differentKey := map[string]string{"Authorization": "Bearer alice", "X-API-Key": "key-2"}
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", differentKey); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("same user with a new key status = %d, want 429 (user bucket empty)", rec.Code)
	}

	sys.advance(time.Second)
	differentUser := map[string]string{"Authorization": "Bearer bob", "X-API-Key": "key-1"}
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", differentUser); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("new user with the same key status = %d, want 429 (apikey bucket empty)", rec.Code)
	}
}

func TestUnauthenticatedRequestUsesOnlyTheIPIdentityKey(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 0.001
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 1
    refill_rate: 0.001
    scope: local
`)

	// Two unauthenticated requests fit the IP bucket. If user or API-key rules
	// were applied without credentials, their single-token buckets would reject
	// the second request.
	for i := 0; i < 2; i++ {
		rec := sys.requestFrom("203.0.113.7", "/resource")
		if rec.Code != http.StatusOK {
			t.Fatalf("unauthenticated request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	if got := sys.requestFrom("203.0.113.7", "/resource").Code; got != http.StatusTooManyRequests {
		t.Fatalf("third unauthenticated request status = %d, want 429 from the IP rule", got)
	}
}

func TestPreAuthIPCheckRejectsBeforeCredentialValidation(t *testing.T) {
	validator := &recordingValidator{credentials: gateway.Credentials{User: "alice", APIKey: "key-1"}}
	sys := newTestSystemWithValidator(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 10
    refill_rate: 1
    scope: local
`, validator)
	headers := map[string]string{"Authorization": "Bearer alice", "X-API-Key": "key-1"}

	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	rejected := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers)
	if rejected.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 from the pre-auth IP check", rejected.Code)
	}
	if got := validator.callCount(); got != 1 {
		t.Fatalf("validator calls = %d, want 1; the pre-auth rejection must not validate credentials", got)
	}
}

func TestPostAuthRejectionConsumesNoIPToken(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 1000
    scope: local
`)
	headers := map[string]string{"Authorization": "Bearer alice"}

	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 from the empty user bucket", rec.Code)
	}

	// The user bucket refills in 1ms. The IP bucket still has its token only if
	// the post-auth rejection did not consume one.
	sys.advance(time.Millisecond)
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("third request status = %d, want 200; a rejected request consumed an IP token", rec.Code)
	}
}

func TestCredentialValidationFailureConsumesNoIPToken(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 1
    scope: local
`)

	invalid := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", map[string]string{"Authorization": "Basic abc"})
	if invalid.Code != http.StatusUnauthorized {
		t.Fatalf("invalid credentials status = %d, want 401", invalid.Code)
	}
	if got := invalid.Header().Get("RateLimit-Limit"); got != "" {
		t.Errorf("401 RateLimit-Limit = %q, want empty", got)
	}

	// The IP bucket is still full, so an unauthenticated request is admitted and
	// consumes its only token.
	allowed := sys.requestFrom("203.0.113.7", "/resource")
	if allowed.Code != http.StatusOK {
		t.Fatalf("unauthenticated request status = %d, want 200; validation failure consumed an IP token", allowed.Code)
	}
	if got := allowed.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("RateLimit-Remaining = %q, want 0", got)
	}
}

func TestIPAllowlistExemptsIPRulesOnly(t *testing.T) {
	sys := newTestSystem(t, `
ip_allowlist:
  - 10.0.0.0/8
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 2
    refill_rate: 1
    scope: local
`)
	headers := map[string]string{"Authorization": "Bearer alice"}

	first := sys.request(http.MethodGet, "/resource", "10.0.0.5:1234", headers)
	if first.Code != http.StatusOK {
		t.Fatalf("first allowlisted request status = %d, want 200", first.Code)
	}
	if got := first.Header().Get("RateLimit-Limit"); got != "2" {
		t.Fatalf("allowlisted RateLimit-Limit = %q, want 2 from the user rule; the IP rule must be omitted", got)
	}
	if got := first.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("allowlisted RateLimit-Remaining = %q, want 1", got)
	}

	if rec := sys.request(http.MethodGet, "/resource", "10.0.0.6:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("second allowlisted request status = %d, want 200", rec.Code)
	}
	if rec := sys.request(http.MethodGet, "/resource", "10.0.0.7:1234", headers); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third allowlisted request status = %d, want 429 from the user rule", rec.Code)
	}

	// A non-allowlisted source still enforces both rules, and the IP bucket is
	// the smaller one, so its values are selected.
	other := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", map[string]string{"Authorization": "Bearer bob"})
	if other.Code != http.StatusOK {
		t.Fatalf("non-allowlisted request status = %d, want 200", other.Code)
	}
	if got := other.Header().Get("RateLimit-Limit"); got != "1" {
		t.Errorf("non-allowlisted RateLimit-Limit = %q, want 1 from the IP rule", got)
	}
}

func TestAllowlistedIPOnlyRequestPassesWithoutHeaders(t *testing.T) {
	sys := newTestSystem(t, `
ip_allowlist:
  - 10.0.0.0/8
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
`)

	allowlisted := sys.requestFrom("10.0.0.5", "/login")
	if allowlisted.Code != http.StatusOK {
		t.Fatalf("allowlisted request status = %d, want 200", allowlisted.Code)
	}
	if got := allowlisted.Header().Get("RateLimit-Limit"); got != "" {
		t.Errorf("allowlisted RateLimit-Limit = %q, want empty", got)
	}

	nonAllowlisted := sys.requestFrom("203.0.113.7", "/login")
	if nonAllowlisted.Code != http.StatusOK {
		t.Fatalf("non-allowlisted request status = %d, want 200", nonAllowlisted.Code)
	}
	if got := nonAllowlisted.Header().Get("RateLimit-Limit"); got != "1" {
		t.Errorf("non-allowlisted RateLimit-Limit = %q, want 1", got)
	}
}

func TestAllowedHeadersUseTheSelectedBucket(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: user-rule
    identity: user
    capacity: 10
    refill_rate: 1
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 2
    refill_rate: 1
    scope: local
`)
	rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", map[string]string{
		"Authorization": "Bearer alice",
		"X-API-Key":     "key-1",
	})

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("RateLimit-Limit = %q, want 2 from the tightest bucket", got)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("RateLimit-Remaining = %q, want 1", got)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "1" {
		t.Errorf("RateLimit-Reset = %q, want 1", got)
	}
}

func TestRejectedHeadersDescribeTheLongestWaitingEmptyBucket(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: user-rule
    identity: user
    capacity: 2
    refill_rate: 1
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 2
    refill_rate: 0.5
    scope: local
`)
	headers := map[string]string{"Authorization": "Bearer alice", "X-API-Key": "key-1"}

	for i := 0; i < 2; i++ {
		if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}

	rejected := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers)
	if rejected.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rejected.Code)
	}
	if got := rejected.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("RateLimit-Limit = %q, want 2", got)
	}
	if got := rejected.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("RateLimit-Remaining = %q, want 0", got)
	}
	if got := rejected.Header().Get("RateLimit-Reset"); got != "4" {
		t.Errorf("RateLimit-Reset = %q, want 4", got)
	}
	if got := rejected.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want 2", got)
	}
}

func TestAPIKeyAloneProducesAllThreeIdentityKeys(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 0.001
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 1
    refill_rate: 1000
    scope: local
`)
	headers := map[string]string{"X-API-Key": "key-1"}

	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	// The API-key bucket refills in 1ms while the derived user bucket does not.
	sys.advance(time.Millisecond)
	if rec := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 from the derived user bucket", rec.Code)
	}
}

func TestIPAllowlistStillEnforcesAPIKeyRules(t *testing.T) {
	sys := newTestSystem(t, `
ip_allowlist:
  - 10.0.0.0/8
rules:
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 2
    refill_rate: 1
    scope: local
`)
	headers := map[string]string{"X-API-Key": "key-1"}

	first := sys.request(http.MethodGet, "/resource", "10.0.0.5:1234", headers)
	if first.Code != http.StatusOK {
		t.Fatalf("first allowlisted request status = %d, want 200", first.Code)
	}
	if got := first.Header().Get("RateLimit-Limit"); got != "2" {
		t.Fatalf("allowlisted RateLimit-Limit = %q, want 2 from the API-key rule; the IP rule must be omitted", got)
	}
	if got := first.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("allowlisted RateLimit-Remaining = %q, want 1", got)
	}

	if rec := sys.request(http.MethodGet, "/resource", "10.0.0.6:1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("second allowlisted request status = %d, want 200", rec.Code)
	}
	if rec := sys.request(http.MethodGet, "/resource", "10.0.0.7:1234", headers); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third allowlisted request status = %d, want 429 from the API-key rule", rec.Code)
	}
}

func TestMetricsExposeDecisionsDurationBucketsEvictionsConfigAndFailOpen(t *testing.T) {
	var logs bytes.Buffer
	sys := newTestSystemWithOptions(t, `
bucket_cap: 2
rules:
  - id: login-burst
    identity: ip
    capacity: 1
    refill_rate: 0.001
    scope: local
    endpoints:
      - exact: /login
`, gateway.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))})

	// One allowed request and one rejected request for the same identity.
	if rec := sys.requestFrom("203.0.113.1", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	if rec := sys.requestFrom("203.0.113.1", "/login"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429", rec.Code)
	}
	// Fill the two-bucket table, then force an LRU eviction.
	if rec := sys.requestFrom("203.0.113.2", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("request B status = %d, want 200", rec.Code)
	}
	if rec := sys.requestFrom("203.0.113.3", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("request C status = %d, want 200", rec.Code)
	}

	metrics := sys.gateway.Metrics()
	for _, want := range []string{
		`ratelimit_decisions_total{rule="login-burst",outcome="allowed"} 3`,
		`ratelimit_decisions_total{rule="login-burst",outcome="rejected"} 1`,
		"# TYPE ratelimit_check_duration_seconds histogram",
		"ratelimit_check_duration_seconds_count",
		"ratelimit_active_buckets 2",
		"ratelimit_evictions_total 1",
		`ratelimit_failopen_total{reason="limiter_error"} 0`,
		"ratelimit_config_version 1",
		"ratelimit_config_reload_failures_total 0",
	} {
		if !strings.Contains(metrics, want) {
			t.Errorf("metrics missing %q:\n%s", want, metrics)
		}
	}
	if strings.Contains(metrics, "203.0.113") {
		t.Errorf("metrics leaked a raw identity value:\n%s", metrics)
	}

	// Polling an unchanged config must not bump the version or count a failure.
	sys.advance(2 * time.Second)
	metrics = sys.gateway.Metrics()
	if !strings.Contains(metrics, "ratelimit_config_version 1") ||
		!strings.Contains(metrics, "ratelimit_config_reload_failures_total 0") {
		t.Errorf("unchanged config poll changed health metrics:\n%s", metrics)
	}

	sys.reload("rules:\n  - id: broken\n    capacity: -1\n")
	metrics = sys.gateway.Metrics()
	if !strings.Contains(metrics, "ratelimit_config_version 1") ||
		!strings.Contains(metrics, "ratelimit_config_reload_failures_total 1") {
		t.Errorf("invalid reload health metrics wrong:\n%s", metrics)
	}
	sys.reload(`
rules:
  - id: signup-burst
    identity: ip
    capacity: 1
    refill_rate: 1
    scope: local
`)
	metrics = sys.gateway.Metrics()
	if !strings.Contains(metrics, "ratelimit_config_version 2") ||
		!strings.Contains(metrics, "ratelimit_config_reload_failures_total 1") {
		t.Errorf("valid reload health metrics wrong:\n%s", metrics)
	}
	if !strings.Contains(logs.String(), `"reason":"`+gateway.ConfigReasonInvalid+`"`) {
		t.Errorf("invalid reload log missing reason:\n%s", logs.String())
	}

	rec := httptest.NewRecorder()
	sys.gateway.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics handler status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Errorf("metrics Content-Type = %q, want text/plain", got)
	}
	if !strings.Contains(rec.Body.String(), "ratelimit_config_version 2") {
		t.Errorf("metrics handler body missing current metrics:\n%s", rec.Body.String())
	}

	t.Run("fail-open", func(t *testing.T) {
		failSys := newTestSystemWithOptions(t, singleRuleConfig, gateway.Options{
			Limiter: failingLimiter{checkErr: errors.New("boom")},
		})
		if rec := failSys.requestFrom("203.0.113.9", "/login"); rec.Code != http.StatusOK {
			t.Fatalf("fail-open request status = %d, want 200", rec.Code)
		}
		failMetrics := failSys.gateway.Metrics()
		if !strings.Contains(failMetrics, `ratelimit_failopen_total{reason="limiter_error"} 1`) {
			t.Errorf("fail-open metric missing or wrong:\n%s", failMetrics)
		}
	})
}

type rejectionLogEntry struct {
	msg          string
	ruleID       string
	identityType string
	endpoint     string
	keyToken     string
}

func parseRejectionLogs(t *testing.T, output string) []rejectionLogEntry {
	t.Helper()
	var entries []rejectionLogEntry
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %v: %s", err, line)
		}
		msg, _ := record["msg"].(string)
		if msg != "rate limit rejection" {
			continue
		}
		entry := rejectionLogEntry{msg: msg}
		entry.ruleID, _ = record["rule_id"].(string)
		entry.identityType, _ = record["identity_type"].(string)
		entry.endpoint, _ = record["endpoint"].(string)
		entry.keyToken, _ = record["key_token"].(string)
		entries = append(entries, entry)
	}
	return entries
}

func TestRejectionLogsAreStructuredSampledAndUseTruncatedKeyTokens(t *testing.T) {
	const secret = "cluster-secret-one"
	const rawUser = "alice"
	const rawIP = "203.0.113.7"
	const rawAPIKey = "super-secret-key"
	configWithSecret := func(secret string, sampleRate string) string {
		return fmt.Sprintf(`
cluster_secret: %s
rejection_log_sample_rate: %s
rules:
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 0.001
    scope: local
    endpoints:
      - prefix: /api
  - id: ip-rule
    identity: ip
    capacity: 1
    refill_rate: 0.001
    scope: local
    endpoints:
      - prefix: /api
`, secret, sampleRate)
	}

	var logs bytes.Buffer
	sys := newTestSystemWithOptions(t, configWithSecret(secret, "1"), gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	headers := map[string]string{
		"Authorization": "Bearer " + rawUser,
		"X-API-Key":     rawAPIKey,
	}
	if rec := sys.request(http.MethodGet, "/api/resource?token=secret", rawIP+":1234", headers); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	if rec := sys.request(http.MethodGet, "/api/resource?token=secret", rawIP+":1234", headers); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429", rec.Code)
	}

	entries := parseRejectionLogs(t, logs.String())
	if len(entries) != 1 {
		t.Fatalf("rejection log entries = %d, want 1; logs=%s", len(entries), logs.String())
	}
	entry := entries[0]
	if entry.ruleID == "" || entry.identityType == "" || entry.endpoint == "" || entry.keyToken == "" {
		t.Fatalf("rejection log missing required fields: %+v", entry)
	}
	if entry.ruleID != "ip-rule" && entry.ruleID != "user-rule" {
		t.Errorf("rule_id = %q, want configured rule id", entry.ruleID)
	}
	if entry.endpoint != "/api/resource" {
		t.Errorf("endpoint = %q, want normalized path without query", entry.endpoint)
	}
	if len(entry.keyToken) != keytoken.TruncatedLength {
		t.Errorf("key_token = %q, want %d-char truncated token", entry.keyToken, keytoken.TruncatedLength)
	}

	// The logged token must be the truncated HMAC of the selected identity key.
	var selectedKey string
	switch entry.identityType {
	case string(limiter.IdentityIP):
		selectedKey = "ip:" + rawIP
	case string(limiter.IdentityUser):
		selectedKey = "user:" + rawUser
	default:
		t.Fatalf("unexpected identity_type %q", entry.identityType)
	}
	wantToken := keytoken.Truncate(keytoken.Derive([]byte(secret), selectedKey))
	if entry.keyToken != wantToken {
		t.Errorf("key_token = %q, want truncated HMAC %q", entry.keyToken, wantToken)
	}

	output := logs.String()
	for _, raw := range []string{rawIP, rawUser, rawAPIKey, "token=secret"} {
		if strings.Contains(output, raw) {
			t.Errorf("rejection logs leaked raw value %q:\n%s", raw, output)
		}
	}

	// Same cluster secret and identity produce the same truncated token.
	var logsAgain bytes.Buffer
	sysAgain := newTestSystemWithOptions(t, configWithSecret(secret, "1"), gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&logsAgain, nil)),
	})
	sysAgain.requestFrom(rawIP, "/api/resource")
	sysAgain.requestFrom(rawIP, "/api/resource")
	againEntries := parseRejectionLogs(t, logsAgain.String())
	if len(againEntries) != 1 {
		t.Fatalf("second system rejection logs = %d, want 1", len(againEntries))
	}
	againKey := keytoken.Truncate(keytoken.Derive([]byte(secret), "ip:"+rawIP))
	if againEntries[0].keyToken != againKey {
		t.Errorf("same secret produced token %q, want %q", againEntries[0].keyToken, againKey)
	}
	if againEntries[0].keyToken != entry.keyToken {
		t.Errorf("same secret and identity produced different tokens: %q vs %q", againEntries[0].keyToken, entry.keyToken)
	}

	// A different cluster secret produces a different token.
	var logsOther bytes.Buffer
	sysOther := newTestSystemWithOptions(t, configWithSecret("cluster-secret-two", "1"), gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&logsOther, nil)),
	})
	sysOther.requestFrom(rawIP, "/api/resource")
	sysOther.requestFrom(rawIP, "/api/resource")
	otherEntries := parseRejectionLogs(t, logsOther.String())
	if len(otherEntries) != 1 {
		t.Fatalf("other-secret rejection logs = %d, want 1", len(otherEntries))
	}
	if otherEntries[0].keyToken == againKey {
		t.Errorf("rotating the cluster secret did not change the key token")
	}

	// Sampling deterministically keeps half of rejections.
	var sampledLogs bytes.Buffer
	sampled := newTestSystemWithOptions(t, configWithSecret(secret, "0.5"), gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&sampledLogs, nil)),
	})
	if rec := sampled.requestFrom(rawIP, "/api/resource"); rec.Code != http.StatusOK {
		t.Fatalf("sampled initial request status = %d, want 200", rec.Code)
	}
	for i := 0; i < 4; i++ {
		if rec := sampled.requestFrom(rawIP, "/api/resource"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("sampled rejection %d status = %d, want 429", i+1, rec.Code)
		}
	}
	if got := len(parseRejectionLogs(t, sampledLogs.String())); got != 2 {
		t.Errorf("sampled rejection logs = %d, want 2 of 4 at rate 0.5", got)
	}

	var disabledLogs bytes.Buffer
	disabled := newTestSystemWithOptions(t, configWithSecret(secret, "0"), gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&disabledLogs, nil)),
	})
	disabled.requestFrom(rawIP, "/api/resource")
	disabled.requestFrom(rawIP, "/api/resource")
	if got := len(parseRejectionLogs(t, disabledLogs.String())); got != 0 {
		t.Errorf("rate 0 emitted %d rejection logs, want 0", got)
	}
}

const shadowRuleConfig = `
rules:
  - id: login-burst
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
    mode: shadow
    endpoints:
      - exact: /login
`

func TestShadowRuleNeverRejectsOrContributesHeadersAndCountsWouldRejects(t *testing.T) {
	const rawIP = "203.0.113.7"
	var logs bytes.Buffer
	sys := newTestSystemWithOptions(t, shadowRuleConfig, gateway.Options{
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})

	for i := 1; i <= 4; i++ {
		rec := sys.requestFrom(rawIP, "/login")
		if rec.Code != http.StatusOK {
			t.Fatalf("shadow request %d status = %d, want 200; body=%s", i, rec.Code, rec.Body.String())
		}
		if rec.Body.String() != "upstream" {
			t.Fatalf("shadow request %d body = %q, want upstream", i, rec.Body.String())
		}
		for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset", "Retry-After"} {
			if got := rec.Header().Get(header); got != "" {
				t.Errorf("shadow request %d %s = %q, want empty", i, header, got)
			}
		}
	}
	if got := sys.upstream.Load(); got != 4 {
		t.Fatalf("upstream requests = %d, want 4", got)
	}
	if got := sys.gateway.Stats().ActiveBuckets; got != 1 {
		t.Fatalf("active buckets = %d, want 1 shadow simulation bucket", got)
	}

	metrics := sys.gateway.Metrics()
	if !strings.Contains(metrics, `ratelimit_would_reject_total{rule="login-burst"} 2`) {
		t.Errorf("would-reject metric missing or wrong:\n%s", metrics)
	}
	if strings.Contains(metrics, "ratelimit_decisions_total{") {
		t.Errorf("shadow rule contributed enforcement decisions:\n%s", metrics)
	}

	var wouldRejectEntries []rejectionLogEntry
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %v: %s", err, line)
		}
		if record["msg"] != "rate limit would reject" {
			continue
		}
		entry := rejectionLogEntry{msg: "rate limit would reject"}
		entry.ruleID, _ = record["rule_id"].(string)
		entry.identityType, _ = record["identity_type"].(string)
		entry.endpoint, _ = record["endpoint"].(string)
		entry.keyToken, _ = record["key_token"].(string)
		wouldRejectEntries = append(wouldRejectEntries, entry)
		if record["mode"] != "shadow" {
			t.Errorf("would-reject log mode = %v, want shadow", record["mode"])
		}
	}
	if len(wouldRejectEntries) != 2 {
		t.Fatalf("would-reject logs = %d, want 2; logs=%s", len(wouldRejectEntries), logs.String())
	}
	for _, entry := range wouldRejectEntries {
		if entry.ruleID != "login-burst" || entry.identityType != "ip" || entry.endpoint != "/login" || entry.keyToken == "" {
			t.Errorf("would-reject log fields incomplete: %+v", entry)
		}
	}
	if strings.Contains(logs.String(), rawIP) {
		t.Errorf("shadow logs leaked raw IP:\n%s", logs.String())
	}
}

func TestShadowSimulationConsumesOnlyWouldBeAllowedAndCarriesIntoEnforce(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: login-burst
    identity: ip
    capacity: 5
    refill_rate: 0.5
    scope: local
    mode: shadow
`)

	// Drain the shadow bucket: five would-be-allowed requests consume tokens.
	for i := 0; i < 5; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
			t.Fatalf("shadow request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	// 1s later only 0.5 tokens exist: the would-be-rejected request must not
	// consume a token.
	sys.advance(time.Second)
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("would-reject shadow request status = %d, want 200", rec.Code)
	}
	if !strings.Contains(sys.gateway.Metrics(), `ratelimit_would_reject_total{rule="login-burst"} 1`) {
		t.Fatalf("would-reject metric missing:\n%s", sys.gateway.Metrics())
	}

	// Another 1s gives 1.0 token; reloading to enforce also advances the poll
	// clock by 2s, adding 1.0 token, for 2.0 total when enforced.
	sys.advance(time.Second)
	sys.reload(`
rules:
  - id: login-burst
    identity: ip
    capacity: 5
    refill_rate: 0.5
    scope: local
    mode: enforce
`)

	rec := sys.requestFrom("203.0.113.7", "/login")
	if rec.Code != http.StatusOK {
		t.Fatalf("first enforced request status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("RateLimit-Remaining = %q, want 1; shadow bucket state was not carried over or a would-reject consumed", got)
	}
}

func TestShadowToEnforceReloadCarriesDrainedBucketWithoutResetBurst(t *testing.T) {
	sys := newTestSystem(t, shadowRuleConfig)
	for i := 0; i < 2; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
			t.Fatalf("shadow request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	// Over-capacity shadow request is a would-reject and consumes nothing.
	if rec := sys.requestFrom("203.0.113.7", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("shadow over-capacity request status = %d, want 200", rec.Code)
	}

	sys.reload(`
rules:
  - id: login-burst
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
    mode: enforce
    endpoints:
      - exact: /login
`)

	// The bucket was drained during shadow and only accrued ~0.002 tokens over
	// the reload window, so enforcement must reject immediately instead of
	// starting from a full bucket.
	rec := sys.requestFrom("203.0.113.7", "/login")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("first enforced request after shadow status = %d, want 429 (no reset burst); headers=%v", rec.Code, rec.Header())
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("enforced RateLimit-Limit = %q, want 2", got)
	}
}

func TestOffRuleCreatesNoBucketsAndMakesNoDecisions(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: disabled
    identity: ip
    capacity: 1
    refill_rate: 0.001
    scope: local
    mode: off
`)

	for i := 0; i < 3; i++ {
		rec := sys.requestFrom("203.0.113.7", "/login")
		if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
			t.Fatalf("off request %d status=%d body=%q, want 200 upstream", i+1, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("RateLimit-Limit"); got != "" {
			t.Errorf("off request RateLimit-Limit = %q, want empty", got)
		}
	}
	if got := sys.gateway.Stats().ActiveBuckets; got != 0 {
		t.Fatalf("off rule active buckets = %d, want 0", got)
	}
	metrics := sys.gateway.Metrics()
	if strings.Contains(metrics, "ratelimit_decisions_total{") || strings.Contains(metrics, "ratelimit_would_reject_total{") {
		t.Errorf("off rule recorded decisions or would-rejects:\n%s", metrics)
	}

	// Switching an active rule to off drops its buckets as well.
	enforced := newTestSystem(t, strings.Replace(`
rules:
  - id: disabled
    identity: ip
    capacity: 1
    refill_rate: 0.001
    scope: local
    mode: off
`, "mode: off", "mode: enforce", 1))
	if rec := enforced.requestFrom("203.0.113.8", "/login"); rec.Code != http.StatusOK {
		t.Fatalf("enforced request status = %d, want 200", rec.Code)
	}
	if got := enforced.gateway.Stats().ActiveBuckets; got != 1 {
		t.Fatalf("active buckets before off reload = %d, want 1", got)
	}
	enforced.reload(`
rules:
  - id: disabled
    identity: ip
    capacity: 1
    refill_rate: 0.001
    scope: local
    mode: off
`)
	if got := enforced.gateway.Stats().ActiveBuckets; got != 0 {
		t.Fatalf("active buckets after switching rule off = %d, want 0", got)
	}
}

func TestMixedRuleModesThroughAssembledGateway(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: enforced-ip
    identity: ip
    capacity: 2
    refill_rate: 0.001
    scope: local
    mode: enforce
  - id: shadow-user
    identity: user
    capacity: 1
    refill_rate: 0.001
    scope: local
    mode: shadow
  - id: off-apikey
    identity: apikey
    capacity: 1
    refill_rate: 0.001
    scope: local
    mode: off
`)
	headers := map[string]string{
		"Authorization": "Bearer alice",
		"X-API-Key":     "key-1",
	}

	first := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers)
	if first.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", first.Code)
	}
	if got := first.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("first RateLimit-Limit = %q, want 2 from enforced rule only", got)
	}
	if got := first.Header().Get("RateLimit-Remaining"); got != "1" {
		t.Errorf("first RateLimit-Remaining = %q, want 1", got)
	}

	// Enforced IP bucket still allows one; shadow user bucket is now empty and
	// would reject, but the request passes with headers from the enforced rule.
	second := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers)
	if second.Code != http.StatusOK {
		t.Fatalf("second request status = %d, want 200 despite shadow would-reject", second.Code)
	}
	if got := second.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("second RateLimit-Limit = %q, want 2", got)
	}
	if got := second.Header().Get("RateLimit-Remaining"); got != "0" {
		t.Errorf("second RateLimit-Remaining = %q, want 0", got)
	}
	if got := second.Header().Get("Retry-After"); got != "" {
		t.Errorf("second Retry-After = %q, want empty", got)
	}
	if got := sys.gateway.Stats().ActiveBuckets; got != 2 {
		t.Fatalf("active buckets = %d, want 2 (enforced ip + shadow user, none for off apikey)", got)
	}
	metrics := sys.gateway.Metrics()
	for _, want := range []string{
		`ratelimit_decisions_total{rule="enforced-ip",outcome="allowed"} 2`,
		`ratelimit_would_reject_total{rule="shadow-user"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Errorf("mixed metrics missing %q:\n%s", want, metrics)
		}
	}
	if strings.Contains(metrics, "off-apikey") {
		t.Errorf("off rule appeared in metrics:\n%s", metrics)
	}

	// The enforced rule now rejects and its 429 headers still come only from
	// the enforced rule set.
	third := sys.request(http.MethodGet, "/resource", "203.0.113.7:1234", headers)
	if third.Code != http.StatusTooManyRequests {
		t.Fatalf("third request status = %d, want 429 from enforced rule", third.Code)
	}
	if got := third.Header().Get("RateLimit-Limit"); got != "2" {
		t.Errorf("third RateLimit-Limit = %q, want 2", got)
	}
}
