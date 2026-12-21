package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/MikelGV/Rate-Limit/internal/limiter"
)

// Snapshot is a validated, immutable view of the local YAML config.
type Snapshot struct {
	TrustedProxies         []netip.Prefix
	IPAllowlist            []netip.Prefix
	Rules                  []limiter.Rule
	BucketCap              int
	ClusterSecret          string
	RejectionLogSampleRate float64
}

type rawConfig struct {
	TrustedProxies         []string  `yaml:"trusted_proxies"`
	IPAllowlist            []string  `yaml:"ip_allowlist"`
	Rules                  []rawRule `yaml:"rules"`
	BucketCap              *int      `yaml:"bucket_cap"`
	ClusterSecret          string    `yaml:"cluster_secret"`
	RejectionLogSampleRate *float64  `yaml:"rejection_log_sample_rate"`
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
		BucketCap:              limiter.DefaultBucketCap,
		ClusterSecret:          raw.ClusterSecret,
		RejectionLogSampleRate: 1,
	}
	if raw.BucketCap != nil {
		if *raw.BucketCap <= 0 {
			return nil, fmt.Errorf("bucket_cap must be positive, got %d", *raw.BucketCap)
		}
		snapshot.BucketCap = *raw.BucketCap
	}
	if raw.RejectionLogSampleRate != nil {
		rate := *raw.RejectionLogSampleRate
		if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 || rate > 1 {
			return nil, fmt.Errorf("rejection_log_sample_rate must be between 0 and 1, got %v", rate)
		}
		snapshot.RejectionLogSampleRate = rate
	}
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
		compiled, err := compileRule(rule)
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

func compileRule(raw rawRule) (limiter.Rule, error) {
	if strings.TrimSpace(raw.ID) == "" {
		return limiter.Rule{}, errors.New("id is required")
	}
	identity := limiter.IdentityType(raw.Identity)
	switch identity {
	case limiter.IdentityUser, limiter.IdentityIP, limiter.IdentityAPIKey:
	default:
		return limiter.Rule{}, fmt.Errorf("identity %q must be one of %q, %q, or %q", raw.Identity, limiter.IdentityUser, limiter.IdentityIP, limiter.IdentityAPIKey)
	}
	scope := limiter.Scope(raw.Scope)
	if scope == "" {
		scope = limiter.ScopeLocal
	}
	if scope != limiter.ScopeLocal {
		return limiter.Rule{}, fmt.Errorf("scope %q is not supported yet; only %q is supported", raw.Scope, limiter.ScopeLocal)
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
