package gateway

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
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
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
	"github.com/MikelGV/Rate-Limit/internal/limiter"
	"github.com/MikelGV/Rate-Limit/internal/metrics"
)

// ConfigPollInterval is how often the gateway re-reads the local YAML config.
const ConfigPollInterval = 2 * time.Second

// StaleDirectiveSyncIntervals is how many sync intervals without a successful
// controller exchange mark this instance's directives stale for alerting.
const StaleDirectiveSyncIntervals = 10

const defaultClusterSecret = "ratelimit-default-cluster-secret"

const (
	decisionOutcomeAllowed  = "allowed"
	decisionOutcomeRejected = "rejected"
)

// Limiter is the rate-limiter core seam. An error from Check or Peek is an
// internal limiter failure and makes the gateway fail open.
type Limiter interface {
	Check(checks []limiter.Check, bucketCap int) (limiter.Decision, error)
	Peek(checks []limiter.Check, bucketCap int) (limiter.Decision, error)
	Stats() limiter.Stats
}

// ControlPlaneClient exchanges one report/directive message with the
// controller. Gateway enforcement never waits on it.
type ControlPlaneClient interface {
	Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error)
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
	Clock         clock.Clock
	ConfigSource  func() ([]byte, error)
	Logger        *slog.Logger
	Validator     Validator
	Limiter       Limiter
	ClusterSecret string
	ControlPlane  ControlPlaneClient
}

// Stats is a snapshot of gateway-local limiter and config health.
type Stats struct {
	limiter.Stats
	FailOpenTotal        uint64
	ConfigVersion        uint64
	ConfigReloadFailures uint64
	HotKeys              int
	ActiveDirectives     int
	GlobalSyncAgeSeconds float64
	DirectivesStale      bool
}

// Gateway is the assembled HTTP gateway: config reload, identity extraction,
// rate-limit checks, observability, and pass-through to the next handler.
type Gateway struct {
	clock         clock.Clock
	source        func() ([]byte, error)
	logger        *slog.Logger
	validator     Validator
	limiter       Limiter
	clusterSecret string
	controlClient ControlPlaneClient
	metrics       *metrics.Registry
	snapshot      atomic.Pointer[config.Snapshot]

	failOpenTotal        atomic.Uint64
	configVersion        atomic.Uint64
	configReloadFailures atomic.Uint64
	rejectionCount       atomic.Uint64

	pollMu      sync.Mutex
	lastPoll    time.Time
	configBytes []byte

	hotTracker  *hotKeyTracker
	hotKeyGauge atomic.Int64

	controlMu       sync.RWMutex
	hasSynced       bool
	instanceCount   int
	directives      map[directiveKey]directiveEntry
	overCapKeys     map[directiveKey]struct{}
	lastSyncSuccess time.Time
	syncCallMu      sync.Mutex
}

type directiveKey struct {
	ruleID   string
	keyToken string
}

type directiveEntry struct {
	share     float64
	expiresAt time.Time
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
	registry := metrics.New()
	registry.EnsureFailOpenReason(FailOpenReasonLimiterError)
	registry.SetConfigVersion(0)
	g := &Gateway{
		clock:           clk,
		source:          opts.ConfigSource,
		logger:          logger,
		validator:       validator,
		limiter:         limiterCore,
		clusterSecret:   opts.ClusterSecret,
		controlClient:   opts.ControlPlane,
		metrics:         registry,
		hotTracker:      newHotKeyTracker(),
		instanceCount:   1,
		directives:      make(map[directiveKey]directiveEntry),
		overCapKeys:     make(map[directiveKey]struct{}),
		lastSyncSuccess: clk.Now(),
	}
	g.snapshot.Store(&config.Snapshot{
		BucketCap:               limiter.DefaultBucketCap,
		RejectionLogSampleRate:  1,
		HotKeyThreshold:         config.DefaultHotKeyThreshold,
		HotKeyCooldownIntervals: config.DefaultHotKeyCooldownIntervals,
		KReport:                 config.DefaultKReport,
	})
	g.lastPoll = clk.Now()
	g.pollConfig(true)
	return g
}

// Stats returns the current active-bucket, eviction, fail-open, config, and
// global-layer health counts.
func (g *Gateway) Stats() Stats {
	limiterStats := g.limiter.Stats()
	snapshot := g.snapshot.Load()
	now := g.clock.Now()
	g.controlMu.RLock()
	activeDirectives := 0
	for _, entry := range g.directives {
		if now.Before(entry.expiresAt) {
			activeDirectives++
		}
	}
	lastSync := g.lastSyncSuccess
	g.controlMu.RUnlock()
	syncAge := 0.0
	if !lastSync.IsZero() {
		syncAge = now.Sub(lastSync).Seconds()
		if syncAge < 0 {
			syncAge = 0
		}
	}
	stale := false
	if g.controlClient != nil && hasEnabledGlobalRule(snapshot) {
		stale = syncAge > float64(StaleDirectiveSyncIntervals)*syncIntervalFor(snapshot).Seconds()
	}
	return Stats{
		Stats:                limiterStats,
		FailOpenTotal:        g.failOpenTotal.Load(),
		ConfigVersion:        g.configVersion.Load(),
		ConfigReloadFailures: g.configReloadFailures.Load(),
		HotKeys:              int(g.hotKeyGauge.Load()),
		ActiveDirectives:     activeDirectives,
		GlobalSyncAgeSeconds: syncAge,
		DirectivesStale:      stale,
	}
}

func hasEnabledGlobalRule(snapshot *config.Snapshot) bool {
	if snapshot == nil {
		return false
	}
	for _, rule := range snapshot.Rules {
		if rule.Scope == limiter.ScopeGlobal && rule.EffectiveMode() != limiter.RuleModeOff {
			return true
		}
	}
	return false
}

// Metrics returns the current metrics in Prometheus text exposition format.
func (g *Gateway) Metrics() string {
	var buf bytes.Buffer
	stats := g.Stats()
	g.metrics.WritePrometheus(&buf, stats.ActiveBuckets, stats.Evictions, metrics.GlobalStats{
		HotKeys:              stats.HotKeys,
		ActiveDirectives:     stats.ActiveDirectives,
		GlobalSyncAgeSeconds: stats.GlobalSyncAgeSeconds,
		DirectivesStale:      stats.DirectivesStale,
	})
	return buf.String()
}

// MetricsHandler serves the current metrics in Prometheus text format.
func (g *Gateway) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(g.Metrics()))
	})
}

func (g *Gateway) failOpen(reason string, err error) {
	g.failOpenTotal.Add(1)
	g.metrics.IncFailOpen(reason)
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
	changed := !bytes.Equal(g.configBytes, data)
	if changed {
		g.configBytes = append([]byte(nil), data...)
		version := g.configVersion.Add(1)
		g.metrics.SetConfigVersion(version)
	}
	g.snapshot.Store(snapshot)
	g.updateStartupInstanceHint(snapshot)
	if changed {
		g.pruneInactiveRuleBuckets(snapshot)
		g.applyGlobalRefillRates(snapshot, g.clock.Now())
	}
}

func (g *Gateway) pruneInactiveRuleBuckets(snapshot *config.Snapshot) {
	pruner, ok := g.limiter.(interface {
		PruneRules(keep map[string]struct{})
	})
	if !ok {
		return
	}
	keep := make(map[string]struct{}, len(snapshot.Rules))
	for _, rule := range snapshot.Rules {
		if rule.EffectiveMode() != limiter.RuleModeOff {
			keep[rule.ID] = struct{}{}
		}
	}
	pruner.PruneRules(keep)
}

func (g *Gateway) updateStartupInstanceHint(snapshot *config.Snapshot) {
	g.controlMu.Lock()
	defer g.controlMu.Unlock()
	if !g.hasSynced && snapshot.InstanceCountHint > 0 {
		g.instanceCount = snapshot.InstanceCountHint
	}
}

// InstanceCount returns the instance count currently used for default shares.
func (g *Gateway) InstanceCount() int {
	g.controlMu.RLock()
	defer g.controlMu.RUnlock()
	if g.instanceCount < 1 {
		return 1
	}
	return g.instanceCount
}

// SyncOnce performs one report/directive exchange with the controller. Errors
// and deadlines are treated as missed intervals and never affect the request
// path.
func (g *Gateway) SyncOnce(ctx context.Context) {
	if g.controlClient == nil {
		return
	}
	g.syncCallMu.Lock()
	defer g.syncCallMu.Unlock()

	snapshot := g.snapshot.Load()
	timeout := snapshot.Controller.Timeout
	if timeout <= 0 {
		timeout = config.DefaultControllerTimeout
	}
	report := g.buildReport(snapshot)
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := g.controlClient.Exchange(callCtx, &controlpb.ExchangeRequest{
		InstanceId: snapshot.InstanceID,
		Report:     &controlpb.Report{HotKeys: report},
	})
	now := g.clock.Now()
	if err == nil && callCtx.Err() != nil {
		// A late response arriving after the sub-interval deadline is a
		// missed interval, not a usable exchange.
		err = callCtx.Err()
	}
	if err != nil {
		if ctx.Err() == nil {
			g.logger.Warn("control plane exchange failed", "error", err)
		}
		g.applyGlobalRefillRates(snapshot, now)
		return
	}
	g.applyExchangeResponse(resp, now)
	g.applyGlobalRefillRates(snapshot, now)
}

// buildReport turns this instance's hot-key tracker state into a capped report
// and records which hot keys fell outside K_report so they stay on the default
// share until they are reported again.
func (g *Gateway) buildReport(snapshot *config.Snapshot) []*controlpb.HotKeyUsage {
	if snapshot == nil {
		return nil
	}
	activeGlobal := make(map[string]struct{}, len(snapshot.Rules))
	for _, rule := range snapshot.Rules {
		if rule.Scope == limiter.ScopeGlobal && rule.EffectiveMode() != limiter.RuleModeOff {
			activeGlobal[rule.ID] = struct{}{}
		}
	}
	var fillRatio func(ruleID, identityKey string) (float64, bool)
	if inspector, ok := g.limiter.(interface {
		FillRatio(ruleID, identityKey string) (float64, bool)
	}); ok {
		fillRatio = inspector.FillRatio
	}
	threshold := snapshot.HotKeyThreshold
	if threshold <= 0 {
		threshold = config.DefaultHotKeyThreshold
	}
	cooldown := snapshot.HotKeyCooldownIntervals
	if cooldown <= 0 {
		cooldown = config.DefaultHotKeyCooldownIntervals
	}
	samples := g.hotTracker.report(activeGlobal, fillRatio, threshold, cooldown)
	g.observeGlobalOvershoot(snapshot, samples)
	limit := snapshot.KReport
	if limit <= 0 {
		limit = config.DefaultKReport
	}
	reported := samples
	var capped []hotKeySample
	if len(samples) > limit {
		reported = samples[:limit]
		capped = samples[limit:]
	}
	secret := g.clusterSecretFor(snapshot)
	report := make([]*controlpb.HotKeyUsage, 0, len(reported))
	for _, sample := range reported {
		report = append(report, &controlpb.HotKeyUsage{
			RuleId:   sample.ruleID,
			KeyToken: keytoken.Derive(secret, sample.identityKey),
			Allowed:  sample.allowed,
			Rejected: sample.rejected,
		})
	}
	overCap := make(map[directiveKey]struct{}, len(capped))
	for _, sample := range capped {
		overCap[directiveKey{
			ruleID:   sample.ruleID,
			keyToken: keytoken.Derive(secret, sample.identityKey),
		}] = struct{}{}
	}
	g.controlMu.Lock()
	g.overCapKeys = overCap
	g.controlMu.Unlock()
	g.hotKeyGauge.Store(int64(len(report)))
	return report
}

// observeGlobalOvershoot records, for each hot key in the interval just
// reported, the local admitted rate divided by that key's effective global
// limit (rule refill rate times its current refill share).
func (g *Gateway) observeGlobalOvershoot(snapshot *config.Snapshot, samples []hotKeySample) {
	if snapshot == nil {
		return
	}
	interval := syncIntervalFor(snapshot).Seconds()
	if interval <= 0 {
		return
	}
	rules := make(map[string]limiter.Rule, len(snapshot.Rules))
	for _, rule := range snapshot.Rules {
		if rule.Scope == limiter.ScopeGlobal {
			rules[rule.ID] = rule
		}
	}
	now := g.clock.Now()
	for _, sample := range samples {
		if sample.allowed+sample.rejected == 0 {
			continue
		}
		rule, ok := rules[sample.ruleID]
		if !ok {
			continue
		}
		effectiveLimit := rule.RefillRate * g.shareFor(rule, sample.identityKey, snapshot, now)
		if effectiveLimit <= 0 {
			continue
		}
		admittedRate := float64(sample.allowed) / interval
		g.metrics.ObserveGlobalOvershoot(rule.ID, admittedRate/effectiveLimit)
	}
}

func (g *Gateway) applyExchangeResponse(resp *controlpb.ExchangeResponse, now time.Time) {
	g.controlMu.Lock()
	defer g.controlMu.Unlock()
	if resp == nil {
		return
	}
	g.lastSyncSuccess = now
	if resp.InstanceCount > 0 {
		g.instanceCount = int(resp.InstanceCount)
	}
	g.hasSynced = true
	next := make(map[directiveKey]directiveEntry, len(resp.Directives))
	for _, directive := range resp.Directives {
		if directive == nil || directive.RuleId == "" || directive.KeyToken == "" {
			continue
		}
		share := directive.Share
		if math.IsNaN(share) || math.IsInf(share, 0) || share <= 0 || share > 1+1e-9 {
			continue
		}
		if directive.TtlMillis <= 0 || directive.TtlMillis > int64(math.MaxInt64)/int64(time.Millisecond) {
			continue
		}
		ttl := time.Duration(directive.TtlMillis) * time.Millisecond
		expiresAt := now.Add(ttl)
		if !expiresAt.After(now) {
			continue
		}
		next[directiveKey{ruleID: directive.RuleId, keyToken: directive.KeyToken}] = directiveEntry{
			share:     share,
			expiresAt: expiresAt,
		}
	}
	g.directives = next
}

func (g *Gateway) shareFor(rule limiter.Rule, identityKey string, snapshot *config.Snapshot, now time.Time) float64 {
	if rule.Scope != limiter.ScopeGlobal {
		return 1
	}
	token := keytoken.Derive(g.clusterSecretFor(snapshot), identityKey)
	g.controlMu.RLock()
	defer g.controlMu.RUnlock()
	n := g.instanceCount
	if n < 1 {
		n = 1
	}
	share := 1 / float64(n)
	key := directiveKey{ruleID: rule.ID, keyToken: token}
	if _, capped := g.overCapKeys[key]; capped {
		// A hot key beyond K_report is not coordinated this interval and stays
		// on the default share even if a stale directive is still present.
		return share
	}
	if entry, ok := g.directives[key]; ok && now.Before(entry.expiresAt) {
		share = entry.share
	}
	return share
}

func (g *Gateway) effectiveRule(rule limiter.Rule, identityKey string, snapshot *config.Snapshot, now time.Time) limiter.Rule {
	if rule.Scope != limiter.ScopeGlobal {
		return rule
	}
	rule.RefillRate *= g.shareFor(rule, identityKey, snapshot, now)
	return rule
}

func (g *Gateway) applyGlobalRefillRates(snapshot *config.Snapshot, now time.Time) {
	if snapshot == nil {
		return
	}
	g.controlMu.Lock()
	for key, entry := range g.directives {
		if !now.Before(entry.expiresAt) {
			delete(g.directives, key)
		}
	}
	g.controlMu.Unlock()

	updater, ok := g.limiter.(interface {
		UpdateRefillRates(now time.Time, rateFor map[string]func(identityKey string) float64)
	})
	if !ok {
		return
	}
	rates := make(map[string]func(identityKey string) float64)
	for _, rule := range snapshot.Rules {
		if rule.Scope != limiter.ScopeGlobal {
			continue
		}
		ruleCopy := rule
		rates[ruleCopy.ID] = func(identityKey string) float64 {
			return ruleCopy.RefillRate * g.shareFor(ruleCopy, identityKey, snapshot, now)
		}
	}
	updater.UpdateRefillRates(now, rates)
}

func (g *Gateway) logConfigFailure(startup bool, reason, startupMsg, reloadMsg string, err any) {
	g.configReloadFailures.Add(1)
	g.metrics.IncConfigReloadFailure()
	msg := reloadMsg
	if startup {
		msg = startupMsg
	}
	g.logger.Error(msg, "reason", reason, "error", err)
}

// Run polls the config every ConfigPollInterval and exchanges reports with the
// controller every sync interval until ctx is done.
func (g *Gateway) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		g.runConfigPoll(ctx)
	}()
	go func() {
		defer wg.Done()
		g.runReporter(ctx)
	}()
	wg.Wait()
}

func (g *Gateway) runConfigPoll(ctx context.Context) {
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

func (g *Gateway) runReporter(ctx context.Context) {
	if g.controlClient == nil {
		return
	}
	for {
		interval := g.currentSyncInterval()
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		start := time.Now()
		g.SyncOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		wait := interval - time.Since(start)
		if wait <= 0 {
			continue
		}
		delay := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			delay.Stop()
			return
		case <-delay.C:
		}
	}
}

func (g *Gateway) currentSyncInterval() time.Duration {
	return syncIntervalFor(g.snapshot.Load())
}

func syncIntervalFor(snapshot *config.Snapshot) time.Duration {
	if snapshot != nil && snapshot.SyncInterval > 0 {
		return snapshot.SyncInterval
	}
	return config.DefaultSyncInterval
}

// Wrap returns an HTTP handler that enforces the current config and forwards
// allowed requests to next.
func (g *Gateway) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := g.snapshot.Load()
		normalizedPath := limiter.NormalizePath(r.URL.Path)

		applicable := make([]limiter.Rule, 0, len(snapshot.Rules))
		for _, rule := range snapshot.Rules {
			if rule.EffectiveMode() == limiter.RuleModeOff {
				continue
			}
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
		now := g.clock.Now()
		preAuth := make([]limiter.Check, 0, len(applicable))
		if hasAddr && !allowlisted {
			for _, rule := range applicable {
				// Shadow rules never reject, so their simulation happens in the
				// post-auth authoritative check only.
				if rule.IdentityType == limiter.IdentityIP && rule.EffectiveMode() == limiter.RuleModeEnforce {
					preAuth = append(preAuth, limiter.Check{
						Rule:        g.effectiveRule(rule, ipKey, snapshot, now),
						IdentityKey: ipKey,
					})
				}
			}
		}
		// A pre-auth limiter failure fails open for the whole request:
		// credential validation still runs, then all limiter rules are skipped.
		limiterFailed := false
		if len(preAuth) > 0 {
			start := g.clock.Now()
			decision, err := g.limiter.Peek(preAuth, snapshot.BucketCap)
			g.observeCheckDuration(start)
			if err != nil {
				g.failOpen(FailOpenReasonLimiterError, err)
				limiterFailed = true
			} else if !decision.Allowed {
				g.recordGlobalOutcomes(preAuth, false)
				g.recordDecisions(preAuth, decisionOutcomeRejected)
				g.logRejection(snapshot, decision, preAuth, normalizedPath)
				writeRateLimited(w, decision)
				return
			}
		}

		credentials, err := g.validator.Validate(r)
		if err != nil {
			writeUnauthorized(w)
			return
		}

		enforced := make([]limiter.Check, 0, len(applicable))
		shadow := make([]limiter.Check, 0, len(applicable))
		for _, rule := range applicable {
			var identityKey string
			switch rule.IdentityType {
			case limiter.IdentityIP:
				if !hasAddr || allowlisted {
					continue
				}
				identityKey = ipKey
			case limiter.IdentityUser:
				if credentials.User == "" {
					continue
				}
				identityKey = userIdentityKey(credentials.User)
			case limiter.IdentityAPIKey:
				if credentials.APIKey == "" {
					continue
				}
				identityKey = apiKeyIdentityKey(credentials.APIKey)
			}
			check := limiter.Check{
				Rule:        g.effectiveRule(rule, identityKey, snapshot, now),
				IdentityKey: identityKey,
			}
			if rule.EffectiveMode() == limiter.RuleModeShadow {
				shadow = append(shadow, check)
			} else {
				enforced = append(enforced, check)
			}
		}
		if (len(enforced) == 0 && len(shadow) == 0) || limiterFailed {
			next.ServeHTTP(w, r)
			return
		}

		var decision limiter.Decision
		hasEnforcedDecision := false
		if len(enforced) > 0 {
			start := g.clock.Now()
			var err error
			decision, err = g.limiter.Check(enforced, snapshot.BucketCap)
			g.observeCheckDuration(start)
			if err != nil {
				g.failOpen(FailOpenReasonLimiterError, err)
				next.ServeHTTP(w, r)
				return
			}
			if !decision.Allowed {
				g.recordGlobalOutcomes(enforced, false)
				g.recordDecisions(enforced, decisionOutcomeRejected)
				g.logRejection(snapshot, decision, enforced, normalizedPath)
				writeRateLimited(w, decision)
				return
			}
			g.recordGlobalOutcomes(enforced, true)
			g.recordDecisions(enforced, decisionOutcomeAllowed)
			hasEnforcedDecision = true
		}

		if len(shadow) > 0 {
			start := g.clock.Now()
			shadowDecision, err := g.limiter.Check(shadow, snapshot.BucketCap)
			g.observeCheckDuration(start)
			if err != nil {
				g.failOpen(FailOpenReasonLimiterError, err)
				next.ServeHTTP(w, r)
				return
			}
			// Check already consumed tokens for a would-be-allowed shadow
			// simulation and left buckets untouched for a would-be-rejection.
			// Either way the request passes; shadow rules never affect headers.
			g.recordGlobalOutcomes(shadow, shadowDecision.Allowed)
			if !shadowDecision.Allowed {
				g.recordWouldRejects(shadow)
				g.logWouldReject(snapshot, shadowDecision, shadow, normalizedPath)
			}
		}

		if hasEnforcedDecision {
			writeRateLimitHeaders(w.Header(), decision)
		}
		next.ServeHTTP(w, r)
	})
}

func (g *Gateway) observeCheckDuration(start time.Time) {
	g.metrics.ObserveCheckDuration(g.clock.Now().Sub(start).Seconds())
}

// recordGlobalOutcomes accumulates demand for global-rule buckets in memory on
// the request path. The background reporter reads and resets it later; no
// network work happens here.
func (g *Gateway) recordGlobalOutcomes(checks []limiter.Check, allowed bool) {
	for _, check := range checks {
		if check.Rule.Scope != limiter.ScopeGlobal {
			continue
		}
		g.hotTracker.record(check.Rule.ID, check.IdentityKey, allowed)
	}
}

func (g *Gateway) recordDecisions(checks []limiter.Check, outcome string) {
	recorded := make(map[string]struct{}, len(checks))
	for _, check := range checks {
		if _, seen := recorded[check.Rule.ID]; seen {
			continue
		}
		recorded[check.Rule.ID] = struct{}{}
		g.metrics.IncDecision(check.Rule.ID, outcome)
	}
}

func (g *Gateway) recordWouldRejects(checks []limiter.Check) {
	recorded := make(map[string]struct{}, len(checks))
	for _, check := range checks {
		if _, seen := recorded[check.Rule.ID]; seen {
			continue
		}
		recorded[check.Rule.ID] = struct{}{}
		g.metrics.IncWouldReject(check.Rule.ID)
	}
}

func (g *Gateway) logRejection(snapshot *config.Snapshot, decision limiter.Decision, checks []limiter.Check, endpoint string) {
	g.logDecision(snapshot, "rate limit rejection", decision, checks, endpoint, nil)
}

func (g *Gateway) logWouldReject(snapshot *config.Snapshot, decision limiter.Decision, checks []limiter.Check, endpoint string) {
	g.logDecision(snapshot, "rate limit would reject", decision, checks, endpoint,
		[]any{"mode", string(limiter.RuleModeShadow)})
}

func (g *Gateway) logDecision(snapshot *config.Snapshot, msg string, decision limiter.Decision, checks []limiter.Check, endpoint string, extra []any) {
	rate := snapshot.RejectionLogSampleRate
	if rate <= 0 {
		return
	}
	if rate < 1 {
		n := g.rejectionCount.Add(1)
		if math.Floor(float64(n)*rate) <= math.Floor(float64(n-1)*rate) {
			return
		}
	}
	check := selectedRejectionCheck(decision, checks)
	token := keytoken.Derive(g.clusterSecretFor(snapshot), check.IdentityKey)
	args := []any{
		"rule_id", check.Rule.ID,
		"identity_type", string(check.Rule.IdentityType),
		"endpoint", endpoint,
		"key_token", keytoken.Truncate(token),
	}
	args = append(args, extra...)
	g.logger.Warn(msg, args...)
}

func selectedRejectionCheck(decision limiter.Decision, checks []limiter.Check) limiter.Check {
	for _, check := range checks {
		if check.Rule.ID == decision.SelectedRuleID && check.IdentityKey == decision.SelectedIdentityKey {
			return check
		}
	}
	for _, check := range checks {
		if check.Rule.ID == decision.SelectedRuleID {
			return check
		}
	}
	return checks[0]
}

func (g *Gateway) clusterSecretFor(snapshot *config.Snapshot) []byte {
	if snapshot != nil && snapshot.ClusterSecret != "" {
		return []byte(snapshot.ClusterSecret)
	}
	if g.clusterSecret != "" {
		return []byte(g.clusterSecret)
	}
	return []byte(defaultClusterSecret)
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
