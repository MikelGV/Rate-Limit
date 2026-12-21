package gateway_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
)

const hotKeyClusterSecret = "test-cluster-secret"

const hotKeyConfig = `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 1
cluster_secret: test-cluster-secret
k_report: 10
controller:
  timeout: 250ms
rules:
  - id: sustained
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
`

func hotKeyToken(identityKey string) string {
	return keytoken.Derive([]byte(hotKeyClusterSecret), identityKey)
}

func TestHotKeyReportThresholdCooldownAndRejection(t *testing.T) {
	t.Run("below threshold is hot and stops after three intervals above", func(t *testing.T) {
		var reports []*controlpb.Report
		client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
			reports = append(reports, req.GetReport())
			return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
		})
		sys := newTestSystemWithOptions(t, hotKeyConfig, gateway.Options{ControlPlane: client})

		// Capacity 10 at 1 token/s: six requests leave 4 tokens, below 50%.
		for i := 0; i < 6; i++ {
			if rec := sys.requestFrom("203.0.113.1", "/"); rec.Code != 200 {
				t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
			}
		}
		// Two requests leave 8 tokens, above the threshold, so this key is cold.
		for i := 0; i < 2; i++ {
			if rec := sys.requestFrom("203.0.113.2", "/"); rec.Code != 200 {
				t.Fatalf("cold request %d status = %d, want 200", i+1, rec.Code)
			}
		}

		sys.gateway.SyncOnce(context.Background())
		if len(reports) != 1 {
			t.Fatalf("reports = %d, want 1", len(reports))
		}
		hotKeys := reports[0].GetHotKeys()
		if len(hotKeys) != 1 {
			t.Fatalf("hot keys = %+v, want only the below-threshold key", hotKeys)
		}
		if hotKeys[0].GetKeyToken() != hotKeyToken("ip:203.0.113.1") ||
			hotKeys[0].GetAllowed() != 6 || hotKeys[0].GetRejected() != 0 {
			t.Fatalf("hot key = %+v, want key 1 allowed=6 rejected=0", hotKeys[0])
		}

		// The bucket refills above 50%. It stays hot for two more reports and
		// stops being reported after three intervals above the threshold.
		sys.clock.Advance(2 * time.Second)
		for i, want := range []int{1, 1, 0} {
			sys.gateway.SyncOnce(context.Background())
			if got := len(reports[len(reports)-1].GetHotKeys()); got != want {
				t.Fatalf("report %d after refill has %d hot keys, want %d", i+1, got, want)
			}
			sys.clock.Advance(time.Second)
		}
	})

	t.Run("a rejection keeps the key hot after refilling above threshold", func(t *testing.T) {
		var report *controlpb.Report
		client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
			report = req.GetReport()
			return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
		})
		sys := newTestSystemWithOptions(t, hotKeyConfig, gateway.Options{ControlPlane: client})

		for i := 0; i < 10; i++ {
			if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
				t.Fatalf("drain request %d status = %d, want 200", i+1, rec.Code)
			}
		}
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 429 {
			t.Fatalf("rejection status = %d, want 429", rec.Code)
		}
		// Ten seconds at 1 token/s refills the bucket fully, above the threshold.
		sys.clock.Advance(10 * time.Second)
		sys.gateway.SyncOnce(context.Background())

		hotKeys := report.GetHotKeys()
		if len(hotKeys) != 1 {
			t.Fatalf("hot keys = %+v, want the rejected key", hotKeys)
		}
		if hotKeys[0].GetRejected() != 1 || hotKeys[0].GetAllowed() != 10 {
			t.Fatalf("hot key = %+v, want allowed=10 rejected=1", hotKeys[0])
		}
	})
}

func TestHotKeyReportCapKeepsExtraKeysOnDefaultShare(t *testing.T) {
	const cappedConfig = `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 1
cluster_secret: test-cluster-secret
k_report: 1
controller:
  timeout: 250ms
rules:
  - id: sustained
    identity: ip
    capacity: 100
    refill_rate: 1
    scope: global
    mode: enforce
`
	keyA := hotKeyToken("ip:203.0.113.1")
	keyB := hotKeyToken("ip:203.0.113.2")
	var report *controlpb.Report
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		report = req.GetReport()
		return &controlpb.ExchangeResponse{
			InstanceCount: 1,
			Directives: []*controlpb.Directive{
				{RuleId: "sustained", KeyToken: keyA, Share: 0.9, TtlMillis: 10_000},
				{RuleId: "sustained", KeyToken: keyB, Share: 0.9, TtlMillis: 10_000},
			},
		}, nil
	})
	sys := newTestSystemWithOptions(t, cappedConfig, gateway.Options{ControlPlane: client})

	for i := 0; i < 60; i++ {
		if rec := sys.requestFrom("203.0.113.1", "/"); rec.Code != 200 {
			t.Fatalf("key A request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	for i := 0; i < 80; i++ {
		if rec := sys.requestFrom("203.0.113.2", "/"); rec.Code != 200 {
			t.Fatalf("key B request %d status = %d, want 200", i+1, rec.Code)
		}
	}

	sys.gateway.SyncOnce(context.Background())
	hotKeys := report.GetHotKeys()
	if len(hotKeys) != 1 || hotKeys[0].GetKeyToken() != keyB {
		t.Fatalf("capped report = %+v, want only the higher-demand key B", hotKeys)
	}

	// Key A is hot but beyond K_report. Even though the controller sent it a
	// 0.9 directive, it must stay on the default share of 1: capacity 100 with
	// 40 tokens left refills the selected bucket at 1 token/s after this
	// request, so Reset is 61s rather than 68s at a 0.9 share.
	rec := sys.requestFrom("203.0.113.1", "/")
	if rec.Code != 200 {
		t.Fatalf("key A request after report status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "61" {
		t.Fatalf("capped key RateLimit-Reset = %q, want 61 at the default share", got)
	}
}

func TestDirectiveChangesOnlyRefillRateAndExpiresToDefaultShare(t *testing.T) {
	key := hotKeyToken("ip:203.0.113.7")
	calls := 0
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		calls++
		if calls > 1 {
			return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
		}
		return &controlpb.ExchangeResponse{
			InstanceCount: 1,
			Directives: []*controlpb.Directive{
				{RuleId: "sustained", KeyToken: key, Share: 0.5, TtlMillis: 2000},
			},
		}, nil
	})
	sys := newTestSystemWithOptions(t, hotKeyConfig, gateway.Options{ControlPlane: client})

	for i := 0; i < 5; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	sys.gateway.SyncOnce(context.Background())

	// Applying the directive leaves the 5 current tokens intact and only
	// halves the refill rate: after consuming one, Reset is (10-4)/0.5 = 12s.
	rec := sys.requestFrom("203.0.113.7", "/")
	if rec.Code != 200 {
		t.Fatalf("request after directive status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "4" {
		t.Fatalf("Remaining after directive = %q, want 4 (current tokens unchanged)", got)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "12" {
		t.Fatalf("Reset after directive = %q, want 12 at a 0.5 share", got)
	}

	// Past the TTL the directive is no longer active and the bucket refills at
	// the default share again: (10 - 4.05) / 1 = 6s.
	sys.clock.Advance(2100 * time.Millisecond)
	if got := sys.gateway.Stats().ActiveDirectives; got != 0 {
		t.Fatalf("active directives after TTL = %d, want 0", got)
	}
	rec = sys.requestFrom("203.0.113.7", "/")
	if rec.Code != 200 {
		t.Fatalf("request after directive expiry status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "6" {
		t.Fatalf("Reset after directive expiry = %q, want 6 at the default share", got)
	}
}

func TestGlobalLayerMetricsExposeHotKeysDirectivesAndSyncAge(t *testing.T) {
	key := hotKeyToken("ip:203.0.113.7")
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		return &controlpb.ExchangeResponse{
			InstanceCount: 1,
			Directives: []*controlpb.Directive{
				{RuleId: "sustained", KeyToken: key, Share: 0.5, TtlMillis: 5000},
			},
		}, nil
	})
	sys := newTestSystemWithOptions(t, hotKeyConfig, gateway.Options{ControlPlane: client})
	for i := 0; i < 6; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	sys.gateway.SyncOnce(context.Background())
	sys.clock.Advance(2 * time.Second)

	metrics := sys.gateway.Metrics()
	for _, want := range []string{
		"ratelimit_hot_keys 1",
		"ratelimit_directives_active 1",
		"ratelimit_global_sync_age_seconds 2",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}
