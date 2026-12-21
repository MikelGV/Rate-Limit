package config

import (
	"net/netip"
	"testing"
	"time"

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

func TestParseGlobalRuleRefillWindowValidation(t *testing.T) {
	accepted, err := Parse([]byte(`
sync_interval: 2s
rules:
  - id: sustained
    identity: user
    capacity: 20
    refill_rate: 1
    scope: global
`))
	if err != nil {
		t.Fatalf("Parse global rule at exactly 10x sync interval returned error: %v", err)
	}
	if len(accepted.Rules) != 1 || accepted.Rules[0].Scope != limiter.ScopeGlobal {
		t.Fatalf("parsed global rule = %+v, want one global rule", accepted.Rules)
	}

	defaultInterval, err := Parse([]byte(`
rules:
  - id: sustained
    identity: user
    capacity: 10
    refill_rate: 1
    scope: global
`))
	if err != nil {
		t.Fatalf("Parse global rule with default 1s interval returned error: %v", err)
	}
	if defaultInterval.SyncInterval != DefaultSyncInterval {
		t.Fatalf("SyncInterval = %v, want %v", defaultInterval.SyncInterval, DefaultSyncInterval)
	}

	rejected := []string{
		`
sync_interval: 1s
rules:
  - id: too-short
    identity: ip
    capacity: 9
    refill_rate: 1
    scope: global
`,
		`
sync_interval: 2s
rules:
  - id: too-short-for-interval
    identity: ip
    capacity: 19
    refill_rate: 1
    scope: global
`,
		`
rules:
  - id: too-short-window
    identity: ip
    capacity: 10
    refill_rate: 2
    scope: global
`,
	}
	for i, yamlConfig := range rejected {
		if _, err := Parse([]byte(yamlConfig)); err == nil {
			t.Fatalf("rejected case %d: Parse accepted a global rule with a refill window below 10x sync interval", i)
		}
	}
}

func TestParseGlobalRuleLocalRuleStillUnrestricted(t *testing.T) {
	snapshot, err := Parse([]byte(`
sync_interval: 10s
rules:
  - id: burst
    identity: ip
    capacity: 1
    refill_rate: 100
    scope: local
`))
	if err != nil {
		t.Fatalf("Parse local rule with short window returned error: %v", err)
	}
	if len(snapshot.Rules) != 1 || snapshot.Rules[0].Scope != limiter.ScopeLocal {
		t.Fatalf("parsed local rule = %+v", snapshot.Rules)
	}
}

func TestParseRejectsUnknownScope(t *testing.T) {
	_, err := Parse([]byte(`
rules:
  - id: bad
    identity: ip
    capacity: 100
    refill_rate: 1
    scope: cluster
`))
	if err == nil {
		t.Fatal("Parse accepted unknown scope")
	}
}

func TestParseInstanceAndControllerSettings(t *testing.T) {
	defaults, err := Parse([]byte("rules: []\n"))
	if err != nil {
		t.Fatalf("Parse defaults returned error: %v", err)
	}
	if defaults.SyncInterval != time.Second {
		t.Errorf("default SyncInterval = %v, want 1s", defaults.SyncInterval)
	}
	if defaults.InstanceCountHint != 1 {
		t.Errorf("default InstanceCountHint = %d, want 1", defaults.InstanceCountHint)
	}
	if defaults.InstanceID != "" {
		t.Errorf("default InstanceID = %q, want empty", defaults.InstanceID)
	}
	if defaults.Controller.Address != "" || defaults.Controller.Token != "" {
		t.Errorf("default Controller = %+v, want empty", defaults.Controller)
	}
	if defaults.Controller.Timeout != DefaultControllerTimeout {
		t.Errorf("default Controller.Timeout = %v, want %v", defaults.Controller.Timeout, DefaultControllerTimeout)
	}

	configured, err := Parse([]byte(`
sync_interval: 2s
instance_id: gateway-a
instance_count_hint: 3
controller:
  address: 127.0.0.1:9091
  token: shared-secret
  timeout: 750ms
rules: []
`))
	if err != nil {
		t.Fatalf("Parse configured returned error: %v", err)
	}
	if configured.SyncInterval != 2*time.Second {
		t.Errorf("SyncInterval = %v, want 2s", configured.SyncInterval)
	}
	if configured.InstanceID != "gateway-a" {
		t.Errorf("InstanceID = %q, want gateway-a", configured.InstanceID)
	}
	if configured.InstanceCountHint != 3 {
		t.Errorf("InstanceCountHint = %d, want 3", configured.InstanceCountHint)
	}
	if configured.Controller.Address != "127.0.0.1:9091" ||
		configured.Controller.Token != "shared-secret" ||
		configured.Controller.Timeout != 750*time.Millisecond {
		t.Errorf("Controller = %+v, want address/token/750ms", configured.Controller)
	}

	shortInterval, err := Parse([]byte(`
sync_interval: 200ms
rules: []
`))
	if err != nil {
		t.Fatalf("Parse short interval returned error: %v", err)
	}
	if shortInterval.Controller.Timeout != 100*time.Millisecond {
		t.Errorf("short interval default Controller.Timeout = %v, want 100ms", shortInterval.Controller.Timeout)
	}
}

func TestParseRejectsInvalidInstanceOrControllerSettings(t *testing.T) {
	invalid := map[string]string{
		"invalid sync interval":  "sync_interval: soon\nrules: []\n",
		"zero sync interval":     "sync_interval: 0s\nrules: []\n",
		"negative sync interval": "sync_interval: -1s\nrules: []\n",
		"zero hint":              "instance_count_hint: 0\nrules: []\n",
		"negative hint":          "instance_count_hint: -2\nrules: []\n",
		"invalid timeout":        "controller:\n  timeout: soon\nrules: []\n",
		"zero timeout":           "controller:\n  timeout: 0s\nrules: []\n",
		"timeout not sub-interval": `
sync_interval: 1s
controller:
  timeout: 1s
rules: []
`,
		"address without token": `
instance_id: gateway-a
controller:
  address: 127.0.0.1:9091
rules: []
`,
		"address without instance id": `
controller:
  address: 127.0.0.1:9091
  token: secret
rules: []
`,
	}
	for name, yamlConfig := range invalid {
		if _, err := Parse([]byte(yamlConfig)); err == nil {
			t.Errorf("%s: Parse accepted invalid config", name)
		}
	}
}
