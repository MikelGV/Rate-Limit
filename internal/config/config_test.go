package config

import (
	"net/netip"
	"testing"

	"github.com/MikelGV/Rate-Limit/internal/limiter"
)

func TestParseAcceptsAllIdentityTypesAndIPAllowlist(t *testing.T) {
	snapshot, err := Parse([]byte(`
ip_allowlist:
  - 10.0.0.0/8
  - 192.0.2.10
rules:
  - id: by-user
    identity: user
    capacity: 1
    refill_rate: 1
  - id: by-ip
    identity: ip
    capacity: 1
    refill_rate: 1
  - id: by-apikey
    identity: apikey
    capacity: 1
    refill_rate: 1
`))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	if len(snapshot.Rules) != 3 {
		t.Fatalf("rules = %d, want 3", len(snapshot.Rules))
	}
	wantIdentities := []limiter.IdentityType{limiter.IdentityUser, limiter.IdentityIP, limiter.IdentityAPIKey}
	for i, want := range wantIdentities {
		if got := snapshot.Rules[i].IdentityType; got != want {
			t.Errorf("rules[%d].IdentityType = %q, want %q", i, got, want)
		}
	}
	if len(snapshot.IPAllowlist) != 2 {
		t.Fatalf("IPAllowlist = %d entries, want 2", len(snapshot.IPAllowlist))
	}
	if got, want := snapshot.IPAllowlist[0], netip.MustParsePrefix("10.0.0.0/8"); got != want {
		t.Errorf("IPAllowlist[0] = %v, want %v", got, want)
	}
	if got, want := snapshot.IPAllowlist[1], netip.MustParsePrefix("192.0.2.10/32"); got != want {
		t.Errorf("IPAllowlist[1] = %v, want %v", got, want)
	}
}

func TestParseUsesDefaultBucketCapWhenOmitted(t *testing.T) {
	snapshot, err := Parse([]byte("rules: []\n"))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	if snapshot.BucketCap != limiter.DefaultBucketCap {
		t.Fatalf("BucketCap = %d, want %d", snapshot.BucketCap, limiter.DefaultBucketCap)
	}
}

func TestParseAcceptsExplicitBucketCap(t *testing.T) {
	snapshot, err := Parse([]byte("bucket_cap: 123\nrules: []\n"))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	if snapshot.BucketCap != 123 {
		t.Fatalf("BucketCap = %d, want 123", snapshot.BucketCap)
	}
}

func TestParseRejectsNonPositiveBucketCap(t *testing.T) {
	for _, value := range []string{"0", "-1"} {
		_, err := Parse([]byte("bucket_cap: " + value + "\nrules: []\n"))
		if err == nil {
			t.Fatalf("Parse accepted bucket_cap %s", value)
		}
	}
}

func TestParseRejectsUnknownIdentity(t *testing.T) {
	_, err := Parse([]byte(`
rules:
  - id: bad
    identity: cookie
    capacity: 1
    refill_rate: 1
`))
	if err == nil {
		t.Fatal("Parse returned nil error for unknown identity")
	}
}

func TestParseRejectsInvalidIPAllowlistEntry(t *testing.T) {
	_, err := Parse([]byte(`
ip_allowlist:
  - not-a-cidr
rules: []
`))
	if err == nil {
		t.Fatal("Parse returned nil error for invalid ip_allowlist entry")
	}
}

func TestParseObservabilitySettingsAndDefaults(t *testing.T) {
	defaults, err := Parse([]byte("rules: []\n"))
	if err != nil {
		t.Fatalf("Parse defaults returned error: %v", err)
	}
	if defaults.ClusterSecret != "" {
		t.Errorf("default ClusterSecret = %q, want empty", defaults.ClusterSecret)
	}
	if defaults.RejectionLogSampleRate != 1 {
		t.Errorf("default RejectionLogSampleRate = %v, want 1", defaults.RejectionLogSampleRate)
	}

	configured, err := Parse([]byte(`
cluster_secret: shared-secret
rejection_log_sample_rate: 0.25
rules: []
`))
	if err != nil {
		t.Fatalf("Parse configured returned error: %v", err)
	}
	if configured.ClusterSecret != "shared-secret" {
		t.Errorf("ClusterSecret = %q, want shared-secret", configured.ClusterSecret)
	}
	if configured.RejectionLogSampleRate != 0.25 {
		t.Errorf("RejectionLogSampleRate = %v, want 0.25", configured.RejectionLogSampleRate)
	}
}

func TestParseRuleModesAndDefault(t *testing.T) {
	snapshot, err := Parse([]byte(`
rules:
  - id: off-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    mode: off
  - id: shadow-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    mode: shadow
  - id: enforce-rule
    identity: ip
    capacity: 1
    refill_rate: 1
    mode: enforce
  - id: default-rule
    identity: ip
    capacity: 1
    refill_rate: 1
`))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	want := []limiter.RuleMode{
		limiter.RuleModeOff,
		limiter.RuleModeShadow,
		limiter.RuleModeEnforce,
		limiter.RuleModeEnforce,
	}
	for i, mode := range want {
		if got := snapshot.Rules[i].Mode; got != mode {
			t.Errorf("rules[%d].Mode = %q, want %q", i, got, mode)
		}
	}

	if _, err := Parse([]byte(`
rules:
  - id: bad-mode
    identity: ip
    capacity: 1
    refill_rate: 1
    mode: log
`)); err == nil {
		t.Fatal("Parse accepted unknown rule mode")
	}
}

func TestParseRejectsOutOfRangeRejectionLogSampleRate(t *testing.T) {
	for _, value := range []string{"-0.1", "1.1", ".nan", ".inf"} {
		_, err := Parse([]byte("rejection_log_sample_rate: " + value + "\nrules: []\n"))
		if err == nil {
			t.Fatalf("Parse accepted rejection_log_sample_rate %s", value)
		}
	}
}
