package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/MikelGV/Rate-Limit/internal/limiter"
)

// DefaultSyncInterval is the default interval between reports and directive
// exchanges with the controller.
const DefaultSyncInterval = time.Second

// DefaultControllerTimeout is the default RPC deadline when not configured.
const DefaultControllerTimeout = 500 * time.Millisecond

// GlobalRuleMinWindowMultiplier is how many sync intervals a global rule's
// refill window must cover.
const GlobalRuleMinWindowMultiplier = 10

// Hot-key reporting defaults.
const (
	DefaultHotKeyThreshold         = 0.5
	DefaultHotKeyCooldownIntervals = 3
	DefaultKReport                 = 1000
)

// ControllerConfig configures how this instance reaches the controller.
type ControllerConfig struct {
	Address string
	Token   string
	Timeout time.Duration
}

// Snapshot is a validated, immutable view of the local YAML config.
type Snapshot struct {
	TrustedProxies          []netip.Prefix
	IPAllowlist             []netip.Prefix
	Rules                   []limiter.Rule
	BucketCap               int
	ClusterSecret           string
	RejectionLogSampleRate  float64
	SyncInterval            time.Duration
	InstanceID              string
	InstanceCountHint       int
	Controller              ControllerConfig
	HotKeyThreshold         float64
	HotKeyCooldownIntervals int
	KReport                 int
}

type rawConfig struct {
	TrustedProxies          []string       `yaml:"trusted_proxies"`
	IPAllowlist             []string       `yaml:"ip_allowlist"`
	Rules                   []rawRule      `yaml:"rules"`
	BucketCap               *int           `yaml:"bucket_cap"`
	ClusterSecret           string         `yaml:"cluster_secret"`
	RejectionLogSampleRate  *float64       `yaml:"rejection_log_sample_rate"`
	SyncInterval            *string        `yaml:"sync_interval"`
	InstanceID              string         `yaml:"instance_id"`
	InstanceCountHint       *int           `yaml:"instance_count_hint"`
	Controller              *rawController `yaml:"controller"`
	HotKeyThreshold         *float64       `yaml:"hot_key_threshold"`
	HotKeyCooldownIntervals *int           `yaml:"hot_key_cooldown_intervals"`
	KReport                 *int           `yaml:"k_report"`
}

type rawController struct {
	Address string  `yaml:"address"`
	Token   string  `yaml:"token"`
	Timeout *string `yaml:"timeout"`
}

type rawRule struct {
	ID         string        `yaml:"id"`
	Identity   string        `yaml:"identity"`
	Capacity   int           `yaml:"capacity"`
	RefillRate float64       `yaml:"refill_rate"`
	Scope      string        `yaml:"scope"`
	Mode       string        `yaml:"mode"`
	Endpoints  []rawEndpoint `yaml:"endpoints"`
}

type rawEndpoint struct {
	Exact  string `yaml:"exact"`
	Prefix string `yaml:"prefix"`
}

// Parse validates YAML config and compiles it into a Snapshot. Any invalid
// rule rejects the whole config.
func Parse(data []byte) (*Snapshot, error) {
	var raw rawConfig
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("config is empty")
		}
		return nil, fmt.Errorf("parse config: %w", err)
	}

	snapshot := &Snapshot{
		BucketCap:               limiter.DefaultBucketCap,
		ClusterSecret:           raw.ClusterSecret,
		RejectionLogSampleRate:  1,
		SyncInterval:            DefaultSyncInterval,
		InstanceID:              strings.TrimSpace(raw.InstanceID),
		InstanceCountHint:       1,
		HotKeyThreshold:         DefaultHotKeyThreshold,
		HotKeyCooldownIntervals: DefaultHotKeyCooldownIntervals,
		KReport:                 DefaultKReport,
	}
	if raw.SyncInterval != nil {
		interval, err := time.ParseDuration(strings.TrimSpace(*raw.SyncInterval))
		if err != nil {
			return nil, fmt.Errorf("invalid sync_interval: %w", err)
		}
		if interval <= 0 {
			return nil, fmt.Errorf("sync_interval must be positive, got %s", *raw.SyncInterval)
		}
		snapshot.SyncInterval = interval
	}
	if raw.InstanceCountHint != nil {
		if *raw.InstanceCountHint <= 0 {
			return nil, fmt.Errorf("instance_count_hint must be positive, got %d", *raw.InstanceCountHint)
		}
		snapshot.InstanceCountHint = *raw.InstanceCountHint
	}
	if raw.BucketCap != nil {
		if *raw.BucketCap <= 0 {
			return nil, fmt.Errorf("bucket_cap must be positive, got %d", *raw.BucketCap)
		}
		snapshot.BucketCap = *raw.BucketCap
	}
	if raw.HotKeyThreshold != nil {
		threshold := *raw.HotKeyThreshold
		if math.IsNaN(threshold) || math.IsInf(threshold, 0) || threshold <= 0 || threshold > 1 {
			return nil, fmt.Errorf("hot_key_threshold must be in (0, 1], got %v", threshold)
		}
		snapshot.HotKeyThreshold = threshold
	}
	if raw.HotKeyCooldownIntervals != nil {
		if *raw.HotKeyCooldownIntervals <= 0 {
			return nil, fmt.Errorf("hot_key_cooldown_intervals must be positive, got %d", *raw.HotKeyCooldownIntervals)
		}
		snapshot.HotKeyCooldownIntervals = *raw.HotKeyCooldownIntervals
	}
	if raw.KReport != nil {
		if *raw.KReport <= 0 {
			return nil, fmt.Errorf("k_report must be positive, got %d", *raw.KReport)
		}
		snapshot.KReport = *raw.KReport
	}
	if raw.RejectionLogSampleRate != nil {
		rate := *raw.RejectionLogSampleRate
		if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 || rate > 1 {
			return nil, fmt.Errorf("rejection_log_sample_rate must be between 0 and 1, got %v", rate)
		}
		snapshot.RejectionLogSampleRate = rate
	}
	controllerConfig, err := compileController(raw.Controller, snapshot.SyncInterval, snapshot.InstanceID)
	if err != nil {
		return nil, err
	}
	snapshot.Controller = controllerConfig
	for _, proxy := range raw.TrustedProxies {
		prefix, err := parseIPOrCIDR(proxy)
		if err != nil {
			return nil, fmt.Errorf("trusted_proxies: %w", err)
		}
		snapshot.TrustedProxies = append(snapshot.TrustedProxies, prefix)
	}
	for _, entry := range raw.IPAllowlist {
		prefix, err := parseIPOrCIDR(entry)
		if err != nil {
			return nil, fmt.Errorf("ip_allowlist: %w", err)
		}
		snapshot.IPAllowlist = append(snapshot.IPAllowlist, prefix)
	}

	seenIDs := make(map[string]struct{}, len(raw.Rules))
	for i, rule := range raw.Rules {
		compiled, err := compileRule(rule, snapshot.SyncInterval)
		if err != nil {
			return nil, fmt.Errorf("rules[%d]: %w", i, err)
		}
		if _, exists := seenIDs[compiled.ID]; exists {
			return nil, fmt.Errorf("rules[%d]: duplicate rule id %q", i, compiled.ID)
		}
		seenIDs[compiled.ID] = struct{}{}
		snapshot.Rules = append(snapshot.Rules, compiled)
	}
	return snapshot, nil
}

func compileController(raw *rawController, syncInterval time.Duration, instanceID string) (ControllerConfig, error) {
	timeout := DefaultControllerTimeout
	if timeout >= syncInterval {
		timeout = syncInterval / 2
	}
	if raw == nil {
		return ControllerConfig{Timeout: timeout}, nil
	}
	config := ControllerConfig{
		Address: strings.TrimSpace(raw.Address),
		Token:   raw.Token,
		Timeout: timeout,
	}
	if raw.Timeout != nil {
		parsed, err := time.ParseDuration(strings.TrimSpace(*raw.Timeout))
		if err != nil {
			return ControllerConfig{}, fmt.Errorf("controller.timeout: %w", err)
		}
		if parsed <= 0 {
			return ControllerConfig{}, fmt.Errorf("controller.timeout must be positive, got %s", *raw.Timeout)
		}
		config.Timeout = parsed
	}
	if config.Timeout >= syncInterval {
		return ControllerConfig{}, fmt.Errorf("controller.timeout %s must be less than sync_interval %s", config.Timeout, syncInterval)
	}
	if config.Address != "" {
		if strings.TrimSpace(config.Token) == "" {
			return ControllerConfig{}, errors.New("controller.token is required when controller.address is set")
		}
		if instanceID == "" {
			return ControllerConfig{}, errors.New("instance_id is required when controller.address is set")
		}
	}
	return config, nil
}

func compileRule(raw rawRule, syncInterval time.Duration) (limiter.Rule, error) {
	if strings.TrimSpace(raw.ID) == "" {
		return limiter.Rule{}, errors.New("id is required")
	}
	identity := limiter.IdentityType(raw.Identity)
	switch identity {
	case limiter.IdentityUser, limiter.IdentityIP, limiter.IdentityAPIKey:
	default:
		return limiter.Rule{}, fmt.Errorf("identity %q must be one of %q, %q, or %q", raw.Identity, limiter.IdentityUser, limiter.IdentityIP, limiter.IdentityAPIKey)
	}
	scope := limiter.Scope(strings.TrimSpace(raw.Scope))
	if scope == "" {
		scope = limiter.ScopeLocal
	}
	if scope != limiter.ScopeLocal && scope != limiter.ScopeGlobal {
		return limiter.Rule{}, fmt.Errorf("scope %q must be one of %q or %q", raw.Scope, limiter.ScopeLocal, limiter.ScopeGlobal)
	}

	mode := limiter.RuleMode(strings.TrimSpace(raw.Mode))
	if mode == "" {
		mode = limiter.RuleModeEnforce
	}
	if mode != limiter.RuleModeOff && mode != limiter.RuleModeShadow && mode != limiter.RuleModeEnforce {
		return limiter.Rule{}, fmt.Errorf("mode %q must be one of %q, %q, or %q", raw.Mode, limiter.RuleModeOff, limiter.RuleModeShadow, limiter.RuleModeEnforce)
	}

	rule := limiter.Rule{
		ID:           raw.ID,
		IdentityType: identity,
		Capacity:     raw.Capacity,
		RefillRate:   raw.RefillRate,
		Scope:        scope,
		Mode:         mode,
	}
	if err := rule.Validate(); err != nil {
		return limiter.Rule{}, err
	}
	if scope == limiter.ScopeGlobal {
		refillWindow := float64(rule.Capacity) / rule.RefillRate
		minWindow := float64(GlobalRuleMinWindowMultiplier) * syncInterval.Seconds()
		if refillWindow+1e-9 < minWindow {
			return limiter.Rule{}, fmt.Errorf(
				"scope %q refill window %gs must be at least %dx sync_interval %s",
				limiter.ScopeGlobal, refillWindow, GlobalRuleMinWindowMultiplier, syncInterval)
		}
	}
	for j, endpoint := range raw.Endpoints {
		matcher, err := compileEndpoint(endpoint)
		if err != nil {
			return limiter.Rule{}, fmt.Errorf("endpoints[%d]: %w", j, err)
		}
		rule.Endpoints = append(rule.Endpoints, matcher)
	}
	return rule, nil
}

func compileEndpoint(raw rawEndpoint) (limiter.EndpointMatcher, error) {
	hasExact := strings.TrimSpace(raw.Exact) != ""
	hasPrefix := strings.TrimSpace(raw.Prefix) != ""
	if hasExact == hasPrefix {
		return limiter.EndpointMatcher{}, errors.New("endpoint must set exactly one of exact or prefix")
	}
	value := raw.Exact
	if hasPrefix {
		value = raw.Prefix
	}
	if strings.ContainsAny(value, "?#") {
		return limiter.EndpointMatcher{}, fmt.Errorf("endpoint matcher %q must not contain a query string or fragment", value)
	}
	if !strings.HasPrefix(value, "/") {
		return limiter.EndpointMatcher{}, fmt.Errorf("endpoint matcher %q must start with /", value)
	}
	normalized := limiter.NormalizePath(value)
	if hasExact {
		return limiter.EndpointMatcher{Exact: normalized}, nil
	}
	return limiter.EndpointMatcher{Prefix: normalized}, nil
}

func parseIPOrCIDR(value string) (netip.Prefix, error) {
	value = strings.TrimSpace(value)
	if strings.Contains(value, "/") {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("invalid CIDR %q: %w", value, err)
		}
		return prefix.Masked(), nil
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("invalid IP or CIDR %q: %w", value, err)
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}
