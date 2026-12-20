package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/clock"
	"github.com/MikelGV/Rate-Limit/internal/config"
	"github.com/MikelGV/Rate-Limit/internal/limiter"
)

// ConfigPollInterval is how often the gateway re-reads the local YAML config.
const ConfigPollInterval = 2 * time.Second

// Limiter is the rate-limiter core seam. An error from Check or Peek is an
// internal limiter failure and makes the gateway fail open.
type Limiter interface {
	Check(checks []limiter.Check, bucketCap int) (limiter.Decision, error)
	Peek(checks []limiter.Check, bucketCap int) (limiter.Decision, error)
	Stats() limiter.Stats
}

// Event reasons are attached to structured logs so alerting rules can select
// on stable values.
const (
	FailOpenReasonLimiterError = "limiter_error"
	ConfigReasonUnavailable    = "config_unavailable"
	ConfigReasonInvalid        = "invalid_config"
)

// Options wires the gateway to its clock, config source, logger, credential
// validator, and limiter.
type Options struct {
	Clock        clock.Clock
	ConfigSource func() ([]byte, error)
	Logger       *slog.Logger
	Validator    Validator
	Limiter      Limiter
}

// Stats is a snapshot of gateway-local limiter health.
type Stats struct {
	limiter.Stats
	FailOpenTotal uint64
}

// Gateway is the assembled HTTP gateway: config reload, identity extraction,
// rate-limit checks, and pass-through to the next handler.
type Gateway struct {
	clock     clock.Clock
	source    func() ([]byte, error)
	logger    *slog.Logger
	validator Validator
	limiter   Limiter
	snapshot  atomic.Pointer[config.Snapshot]

	failOpenTotal atomic.Uint64

	pollMu   sync.Mutex
	lastPoll time.Time
}

// New builds a gateway and loads the startup config. Missing or invalid
// startup config leaves the gateway running with no rules (fail-open).
func New(opts Options) *Gateway {
	clk := opts.Clock
	if clk == nil {
		clk = clock.System{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	validator := opts.Validator
	if validator == nil {
		validator = StubValidator{}
	}
	limiterCore := opts.Limiter
	if limiterCore == nil {
		limiterCore = limiter.New(clk)
	}
	g := &Gateway{
		clock:     clk,
		source:    opts.ConfigSource,
		logger:    logger,
		validator: validator,
		limiter:   limiterCore,
	}
	g.snapshot.Store(&config.Snapshot{BucketCap: limiter.DefaultBucketCap})
	g.lastPoll = clk.Now()
	g.pollConfig(true)
	return g
}

// Stats returns the current active-bucket, eviction, and fail-open counts.
func (g *Gateway) Stats() Stats {
	return Stats{
		Stats:         g.limiter.Stats(),
		FailOpenTotal: g.failOpenTotal.Load(),
	}
}

func (g *Gateway) failOpen(reason string, err error) {
	g.failOpenTotal.Add(1)
	g.logger.Error("limiter internal error; failing open", "reason", reason, "error", err)
}

// PollIfDue re-reads the config when ConfigPollInterval has elapsed on the
// injected clock.
func (g *Gateway) PollIfDue() {
	g.pollMu.Lock()
	defer g.pollMu.Unlock()
	now := g.clock.Now()
	if now.Sub(g.lastPoll) < ConfigPollInterval {
		return
	}
	g.lastPoll = now
	g.pollConfig(false)
}

// pollConfig reads and validates the config. A valid config swaps atomically;
// an invalid config is rejected and the last good snapshot stays active. At
// startup, a missing or invalid source leaves the gateway running with no rules
// and emits an error log suitable for alerting.
func (g *Gateway) pollConfig(startup bool) {
	if g.source == nil {
		g.logConfigFailure(startup, ConfigReasonUnavailable,
			"startup config unavailable; continuing with no rules",
			"config reload failed; keeping last good config",
			"config source is not configured")
		return
	}
	data, err := g.source()
	if err != nil {
		g.logConfigFailure(startup, ConfigReasonUnavailable,
			"startup config unavailable; continuing with no rules",
			"config reload failed; keeping last good config",
			err)
		return
	}
	snapshot, err := config.Parse(data)
	if err != nil {
		g.logConfigFailure(startup, ConfigReasonInvalid,
			"startup config invalid; continuing with no rules",
			"invalid config reload rejected; keeping last good config",
			err)
		return
	}
	g.snapshot.Store(snapshot)
}

func (g *Gateway) logConfigFailure(startup bool, reason, startupMsg, reloadMsg string, err any) {
	msg := reloadMsg
	if startup {
		msg = startupMsg
	}
	g.logger.Error(msg, "reason", reason, "error", err)
}

// Run polls the config every ConfigPollInterval until ctx is done.
func (g *Gateway) Run(ctx context.Context) {
	ticker := time.NewTicker(ConfigPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.PollIfDue()
		}
	}
}

// Wrap returns an HTTP handler that enforces the current config and forwards
// allowed requests to next.
func (g *Gateway) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := g.snapshot.Load()
		normalizedPath := limiter.NormalizePath(r.URL.Path)

		applicable := make([]limiter.Rule, 0, len(snapshot.Rules))
		for _, rule := range snapshot.Rules {
			if !rule.MatchesPath(normalizedPath) {
				continue
			}
			applicable = append(applicable, rule)
		}
		if len(applicable) == 0 {
			next.ServeHTTP(w, r)
			return
		}

		addr, hasAddr := extractClientIP(r, snapshot.TrustedProxies)
		allowlisted := hasAddr && containsAddr(addr, snapshot.IPAllowlist)
		ipKey := ""
		if hasAddr {
			ipKey = ipIdentityKey(addr)
		}

		// The pre-auth check protects credential validation without consuming
		// tokens, so a later post-auth rejection cannot spend an IP token.
		preAuth := make([]limiter.Check, 0, len(applicable))
		if hasAddr && !allowlisted {
			for _, rule := range applicable {
				if rule.IdentityType == limiter.IdentityIP {
					preAuth = append(preAuth, limiter.Check{Rule: rule, IdentityKey: ipKey})
				}
			}
		}
		// A pre-auth limiter failure fails open for the whole request:
		// credential validation still runs, then all limiter rules are skipped.
		limiterFailed := false
		if len(preAuth) > 0 {
			decision, err := g.limiter.Peek(preAuth, snapshot.BucketCap)
			if err != nil {
				g.failOpen(FailOpenReasonLimiterError, err)
				limiterFailed = true
			} else if !decision.Allowed {
				writeRateLimited(w, decision)
				return
			}
		}

		credentials, err := g.validator.Validate(r)
		if err != nil {
			writeUnauthorized(w)
			return
		}

		checks := make([]limiter.Check, 0, len(applicable))
		for _, rule := range applicable {
			switch rule.IdentityType {
			case limiter.IdentityIP:
				if !hasAddr || allowlisted {
					continue
				}
				checks = append(checks, limiter.Check{Rule: rule, IdentityKey: ipKey})
			case limiter.IdentityUser:
				if credentials.User == "" {
					continue
				}
				checks = append(checks, limiter.Check{Rule: rule, IdentityKey: userIdentityKey(credentials.User)})
			case limiter.IdentityAPIKey:
				if credentials.APIKey == "" {
					continue
				}
				checks = append(checks, limiter.Check{Rule: rule, IdentityKey: apiKeyIdentityKey(credentials.APIKey)})
			}
		}
		if len(checks) == 0 || limiterFailed {
			next.ServeHTTP(w, r)
			return
		}

		decision, err := g.limiter.Check(checks, snapshot.BucketCap)
		if err != nil {
			g.failOpen(FailOpenReasonLimiterError, err)
			next.ServeHTTP(w, r)
			return
		}
		if !decision.Allowed {
			writeRateLimited(w, decision)
			return
		}
		writeRateLimitHeaders(w.Header(), decision)
		next.ServeHTTP(w, r)
	})
}

func writeRateLimitHeaders(header http.Header, decision limiter.Decision) {
	header.Set("RateLimit-Limit", strconv.Itoa(decision.Limit))
	header.Set("RateLimit-Remaining", strconv.Itoa(decision.Remaining))
	header.Set("RateLimit-Reset", strconv.Itoa(decision.ResetSeconds))
}

func writeRateLimited(w http.ResponseWriter, decision limiter.Decision) {
	header := w.Header()
	writeRateLimitHeaders(header, decision)
	header.Set("Content-Type", "application/json")
	header.Set("Retry-After", strconv.Itoa(decision.RetryAfterSeconds))
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = fmt.Fprintf(w, `{"error":"rate_limited","retry_after":%d}`, decision.RetryAfterSeconds)
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
}

func extractClientIP(r *http.Request, trustedProxies []netip.Prefix) (netip.Addr, bool) {
	peer, ok := parseAddr(r.RemoteAddr)
	if !ok {
		return netip.Addr{}, false
	}
	if !isTrustedProxy(peer, trustedProxies) {
		return peer, true
	}

	var forwarded []netip.Addr
	for _, headerValue := range r.Header.Values("X-Forwarded-For") {
		for _, part := range strings.Split(headerValue, ",") {
			addr, ok := parseAddr(strings.TrimSpace(part))
			if ok {
				forwarded = append(forwarded, addr)
			}
		}
	}
	if len(forwarded) == 0 {
		return peer, true
	}
	for i := len(forwarded) - 1; i >= 0; i-- {
		if !isTrustedProxy(forwarded[i], trustedProxies) {
			return forwarded[i], true
		}
	}
	return forwarded[0], true
}

func parseAddr(value string) (netip.Addr, bool) {
	host := value
	if h, _, err := net.SplitHostPort(value); err == nil {
		host = h
	} else {
		host = strings.Trim(value, "[]")
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	addr = addr.WithZone("").Unmap()
	return addr, true
}

func isTrustedProxy(addr netip.Addr, trusted []netip.Prefix) bool {
	return containsAddr(addr, trusted)
}

func containsAddr(addr netip.Addr, prefixes []netip.Prefix) bool {
	for _, prefix := range prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func ipIdentityKey(addr netip.Addr) string {
	addr = addr.Unmap()
	if addr.Is6() {
		prefix := netip.PrefixFrom(addr, 64).Masked()
		return identityKey(limiter.IdentityIP, prefix.String())
	}
	return identityKey(limiter.IdentityIP, addr.String())
}

func userIdentityKey(user string) string {
	return identityKey(limiter.IdentityUser, user)
}

func apiKeyIdentityKey(apiKey string) string {
	return identityKey(limiter.IdentityAPIKey, apiKey)
}

func identityKey(identityType limiter.IdentityType, value string) string {
	return string(identityType) + ":" + value
}
