package controller_test

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
)

func hotKey(ruleID, keyToken string, allowed, rejected uint64) *controlpb.HotKeyUsage {
	return &controlpb.HotKeyUsage{
		RuleId:   ruleID,
		KeyToken: keyToken,
		Allowed:  allowed,
		Rejected: rejected,
	}
}

func exchangeHotKeys(t *testing.T, svc *controller.Service, instanceID string, keys ...*controlpb.HotKeyUsage) *controlpb.ExchangeResponse {
	t.Helper()
	resp, err := svc.Exchange(context.Background(), &controlpb.ExchangeRequest{
		InstanceId: instanceID,
		Report:     &controlpb.Report{HotKeys: keys},
	})
	if err != nil {
		t.Fatalf("Exchange(%q) returned error: %v", instanceID, err)
	}
	return resp
}

func findDirectiveShare(resp *controlpb.ExchangeResponse, keyToken string) (float64, bool) {
	for _, directive := range resp.GetDirectives() {
		if directive.GetKeyToken() == keyToken {
			return directive.GetShare(), true
		}
	}
	return 0, false
}

func directiveShare(t *testing.T, resp *controlpb.ExchangeResponse, keyToken string) float64 {
	t.Helper()
	share, ok := findDirectiveShare(resp, keyToken)
	if !ok {
		t.Fatalf("no directive for key token %q in %+v", keyToken, resp.GetDirectives())
	}
	return share
}

func approxEqual(a, b, tolerance float64) bool {
	return math.Abs(a-b) <= tolerance
}

func TestExchangeComputesDemandProportionalSharesWithFloor(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          time.Second,
		KDirective:            10,
		ShareFloor:            0.1,
		DirectiveTTLIntervals: 3,
		EWMAIntervals:         3,
	}, controller.Options{Clock: clk})

	exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 90, 0))
	respB := exchangeHotKeys(t, svc, "b", hotKey("sustained", "key-1", 10, 0))
	if got := directiveShare(t, respB, "key-1"); !approxEqual(got, 0.1, 1e-9) {
		t.Fatalf("b share with two instances = %v, want 0.1", got)
	}

	// A third instance with no demand for the key is still live and gets the
	// floor: 10% of the default share 1/3.
	respC := exchangeHotKeys(t, svc, "c")
	respA := exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 90, 0))
	shareA := directiveShare(t, respA, "key-1")
	shareC := directiveShare(t, respC, "key-1")
	floor := 0.1 / 3
	if shareC < floor-1e-9 {
		t.Fatalf("idle instance share = %v, want at least floor %v", shareC, floor)
	}
	if !approxEqual(shareA, 0.87, 1e-9) || !approxEqual(shareC, floor, 1e-9) {
		t.Fatalf("shares = a:%v c:%v, want a:0.87 c:%v", shareA, shareC, floor)
	}
	respB = exchangeHotKeys(t, svc, "b", hotKey("sustained", "key-1", 10, 0))
	shareB := directiveShare(t, respB, "key-1")
	if sum := shareA + shareB + shareC; !approxEqual(sum, 1, 1e-9) {
		t.Fatalf("shares sum = %v, want 1 (a:%v b:%v c:%v)", sum, shareA, shareB, shareC)
	}
	if shareB < floor-1e-9 {
		t.Fatalf("b share = %v, want at least floor %v", shareB, floor)
	}
}

func TestExchangeZeroDemandUsesDefaultShare(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
	}, controller.Options{Clock: clk})
	exchangeHotKeys(t, svc, "a")
	exchangeHotKeys(t, svc, "b")
	resp := exchangeHotKeys(t, svc, "a", hotKey("sustained", "idle-key", 0, 0))
	if got := directiveShare(t, resp, "idle-key"); !approxEqual(got, 0.5, 1e-9) {
		t.Fatalf("zero-demand share = %v, want 1/N = 0.5", got)
	}
}

func TestExchangeDirectivesCappedAndIncludeUnseenKeys(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          time.Second,
		KDirective:            2,
		ShareFloor:            0.1,
		DirectiveTTLIntervals: 3,
		EWMAIntervals:         3,
	}, controller.Options{Clock: clk})

	exchangeHotKeys(t, svc, "a",
		hotKey("sustained", "hottest", 100, 0),
		hotKey("sustained", "second", 50, 0),
		hotKey("sustained", "third", 10, 0),
	)
	exchangeHotKeys(t, svc, "b")
	resp := exchangeHotKeys(t, svc, "b")

	if got := len(resp.GetDirectives()); got != 2 {
		t.Fatalf("directives = %d, want K_directive 2", got)
	}
	seen := make(map[string]bool)
	for _, directive := range resp.GetDirectives() {
		seen[directive.GetKeyToken()] = true
		if directive.GetShare() <= 0 {
			t.Fatalf("directive share = %v, want positive", directive.GetShare())
		}
		if directive.GetTtlMillis() != 3000 {
			t.Fatalf("directive ttl = %d, want 3000ms", directive.GetTtlMillis())
		}
	}
	if !seen["hottest"] || !seen["second"] || seen["third"] {
		t.Fatalf("directive keys = %v, want hottest and second only", seen)
	}
}

func TestExchangeSmoothsDemandAndConvergesAfterAStepChange(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          time.Second,
		KDirective:            10,
		ShareFloor:            0.1,
		DirectiveTTLIntervals: 3,
		EWMAIntervals:         3,
	}, controller.Options{Clock: clk})

	// Both instances start with equal demand.
	respA := exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0))
	respB := exchangeHotKeys(t, svc, "b", hotKey("sustained", "key-1", 100, 0))
	if got := directiveShare(t, respB, "key-1"); !approxEqual(got, 0.5, 1e-9) {
		t.Fatalf("initial b share = %v, want 0.5", got)
	}

	// Traffic moves entirely from a to b. EWMA smoothing makes the shares
	// converge over several intervals instead of jumping at once.
	for i := 0; i < 10; i++ {
		clk.Advance(time.Second)
		exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 0, 0))
		respB = exchangeHotKeys(t, svc, "b", hotKey("sustained", "key-1", 100, 0))
	}
	shareB := directiveShare(t, respB, "key-1")
	respA = exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 0, 0))
	shareA := directiveShare(t, respA, "key-1")
	if shareB < 0.94 {
		t.Fatalf("b share after convergence = %v, want at least 0.94", shareB)
	}
	if shareA > 0.06 {
		t.Fatalf("a share after convergence = %v, want at most 0.06", shareA)
	}
	if sum := shareA + shareB; !approxEqual(sum, 1, 1e-9) {
		t.Fatalf("converged shares sum = %v, want 1", sum)
	}
}

func TestExchangeObserveComputesAndLogsWithoutDirectives(t *testing.T) {
	clk := newFakeClock()
	var logs bytes.Buffer
	svc := controller.New(controller.Config{
		Mode:         controller.ModeObserve,
		SyncInterval: time.Second,
	}, controller.Options{
		Clock:  clk,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	resp := exchangeHotKeys(t, svc, "a", hotKey("sustained", "abcdef0123456789abcdef", 10, 0))
	if got := len(resp.GetDirectives()); got != 0 {
		t.Fatalf("observe directives = %d, want none", got)
	}
	logged := logs.String()
	if !strings.Contains(logged, "computed refill share") ||
		!strings.Contains(logged, `"key_token":"abcdef0123456789"`) {
		t.Fatalf("observe logs = %q, want computed share with truncated token", logged)
	}
}

func TestExchangeOffModeSendsNoDirectives(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeOff,
		SyncInterval: time.Second,
	}, controller.Options{Clock: clk})
	exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0))
	resp := exchangeHotKeys(t, svc, "b", hotKey("sustained", "key-1", 100, 0))
	if got := len(resp.GetDirectives()); got != 0 {
		t.Fatalf("off-mode directives = %d, want none", got)
	}
}
