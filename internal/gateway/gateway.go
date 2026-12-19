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

// Options wires the gateway to its clock, config source, and logger.
type Options struct {
	Clock        clock.Clock
	ConfigSource func() ([]byte, error)
	Logger       *slog.Logger
}

// Gateway is the assembled HTTP gateway: config reload, identity extraction,
// rate-limit checks, and pass-through to the next handler.
type Gateway struct {
	clock    clock.Clock
	source   func() ([]byte, error)
	logger   *slog.Logger
	limiter  *limiter.Limiter
	snapshot atomic.Pointer[config.Snapshot]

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
	g := &Gateway{
		clock:   clk,
		source:  opts.ConfigSource,
		logger:  logger,
		limiter: limiter.New(clk),
	}
	g.snapshot.Store(&config.Snapshot{})
	g.lastPoll = clk.Now()
	g.pollConfig()
	return g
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
	g.pollConfig()
}

// pollConfig reads and validates the config. A valid config swaps atomically;
// an invalid config is rejected and the last good snapshot stays active.
func (g *Gateway) pollConfig() {
	if g.source == nil {
		g.logger.Error("config source is not configured")
		return
	}
	data, err := g.source()
	if err != nil {
		g.logger.Error("failed to read config; keeping last good config", "error", err)
		return
	}
	snapshot, err := config.Parse(data)
	if err != nil {
		g.logger.Error("invalid config; keeping last good config", "error", err)
		return
	}
	g.snapshot.Store(snapshot)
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
			if rule.IdentityType == limiter.IdentityIP && rule.MatchesPath(normalizedPath) {
				applicable = append(applicable, rule)
			}
		}
		if len(applicable) == 0 {
			next.ServeHTTP(w, r)
			return
		}

		addr, ok := extractClientIP(r, snapshot.TrustedProxies)
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		identityKey := ipIdentityKey(addr)

		checks := make([]limiter.Check, 0, len(applicable))
		for _, rule := range applicable {
			checks = append(checks, limiter.Check{Rule: rule, IdentityKey: identityKey})
		}
		decision := g.limiter.Check(checks)

		header := w.Header()
		header.Set("RateLimit-Limit", strconv.Itoa(decision.Limit))
		header.Set("RateLimit-Remaining", strconv.Itoa(decision.Remaining))
		header.Set("RateLimit-Reset", strconv.Itoa(decision.ResetSeconds))

		if !decision.Allowed {
			header.Set("Content-Type", "application/json")
			header.Set("Retry-After", strconv.Itoa(decision.RetryAfterSeconds))
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = fmt.Fprintf(w, `{"error":"rate_limited","retry_after":%d}`, decision.RetryAfterSeconds)
			return
		}

		next.ServeHTTP(w, r)
	})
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
	for _, prefix := range trusted {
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
		return string(limiter.IdentityIP) + ":" + prefix.String()
	}
	return string(limiter.IdentityIP) + ":" + addr.String()
}
