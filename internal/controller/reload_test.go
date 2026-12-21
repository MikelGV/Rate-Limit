package controller_test

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
)

func writeControllerConfig(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write controller config: %v", err)
	}
}

func TestReloadFromFileSwitchesControllerModes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.yaml")
	writeControllerConfig(t, path, "mode: off\ntoken: shared-secret\nsync_interval: 1s\n")

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	clk := newFakeClock()
	cfg := controller.LoadConfig(path, logger)
	svc := controller.New(cfg, controller.Options{Clock: clk, Logger: logger})

	key := hotKey("sustained", "key-1", 100, 0)
	if resp := exchangeHotKeys(t, svc, "a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("off-mode directives = %d, want none", len(resp.GetDirectives()))
	}
	if strings.Contains(logs.String(), "computed refill share") {
		t.Fatalf("off mode logged share computation: %s", logs.String())
	}

	// Reloading off -> observe computes and logs shares but sends no
	// directives.
	writeControllerConfig(t, path, "mode: observe\ntoken: shared-secret\nsync_interval: 1s\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile observe failed; logs=%s", logs.String())
	}
	beforeObserve := logs.Len()
	if resp := exchangeHotKeys(t, svc, "a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("observe-mode directives = %d, want none", len(resp.GetDirectives()))
	}
	observeLogs := logs.String()[beforeObserve:]
	if !strings.Contains(observeLogs, "computed refill share") || !strings.Contains(observeLogs, `"share":1`) {
		t.Fatalf("observe logs = %q, want computed share 1", observeLogs)
	}

	// Reloading observe -> apply sends directives for computed shares.
	writeControllerConfig(t, path, "mode: apply\ntoken: shared-secret\nsync_interval: 1s\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile apply failed; logs=%s", logs.String())
	}
	resp := exchangeHotKeys(t, svc, "a", key)
	if len(resp.GetDirectives()) != 1 || resp.GetDirectives()[0].GetShare() != 1 {
		t.Fatalf("apply-mode directives = %+v, want one directive with share 1", resp.GetDirectives())
	}

	// An invalid reload is rejected and the last good mode stays active.
	writeControllerConfig(t, path, "mode: unsafe\ntoken: shared-secret\n")
	if controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile accepted invalid mode; logs=%s", logs.String())
	}
	if resp := exchangeHotKeys(t, svc, "a", key); len(resp.GetDirectives()) != 1 {
		t.Fatalf("directives after invalid reload = %d, want 1", len(resp.GetDirectives()))
	}

	// Reloading back to off skips share computation again.
	writeControllerConfig(t, path, "mode: off\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile off failed; logs=%s", logs.String())
	}
	beforeOff := logs.Len()
	if resp := exchangeHotKeys(t, svc, "a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("off-mode directives after reload = %d, want none", len(resp.GetDirectives()))
	}
	if strings.Contains(logs.String()[beforeOff:], "computed refill share") {
		t.Fatalf("off mode after reload logged share computation: %s", logs.String()[beforeOff:])
	}
}

func TestInvalidDirectModeFallsBackSafely(t *testing.T) {
	svc := controller.New(controller.Config{
		Mode:         controller.Mode("unsafe"),
		SyncInterval: time.Second,
	}, controller.Options{Clock: newFakeClock()})
	if resp := exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0)); len(resp.GetDirectives()) != 0 {
		t.Fatalf("unrecognised constructor mode directives = %+v, want none (off)", resp.GetDirectives())
	}

	apply := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
	}, controller.Options{Clock: newFakeClock()})
	apply.Reload(controller.Config{Mode: controller.Mode("unsafe"), SyncInterval: time.Second})
	if resp := exchangeHotKeys(t, apply, "a", hotKey("sustained", "key-1", 100, 0)); len(resp.GetDirectives()) != 1 {
		t.Fatalf("unrecognised reload mode directives = %v, want mode kept at apply", resp.GetDirectives())
	}
}

func TestReloadChangesOnlyMode(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:                  controller.ModeOff,
		SyncInterval:          time.Second,
		KDirective:            10,
		ShareFloor:            0.1,
		DirectiveTTLIntervals: 3,
		EWMAIntervals:         3,
	}, controller.Options{Clock: clk})

	// Reloading to apply with different tunables keeps the startup sync
	// interval and share tuning; only the mode switches.
	svc.Reload(controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          10 * time.Second,
		KDirective:            1,
		ShareFloor:            0.5,
		DirectiveTTLIntervals: 1,
		EWMAIntervals:         1,
	})
	resp := exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0))
	if len(resp.GetDirectives()) != 1 {
		t.Fatalf("directives after mode-only reload = %v, want one", resp.GetDirectives())
	}
	if got := resp.GetDirectives()[0].GetTtlMillis(); got != 3000 {
		t.Fatalf("directive ttl after mode-only reload = %dms, want startup ttl 3000ms", got)
	}

	// Five sync intervals after its only heartbeat, the instance still has
	// its startup 3-interval liveness window rather than the ignored 10s one.
	clk.Advance(2 * time.Second)
	resp = exchangeHotKeys(t, svc, "b")
	if got := resp.GetInstanceCount(); got != 2 {
		t.Fatalf("N after 2s = %d, want 2 (startup liveness window)", got)
	}
	clk.Advance(4 * time.Second)
	resp = exchangeHotKeys(t, svc, "b")
	if got := resp.GetInstanceCount(); got != 1 {
		t.Fatalf("N after 6s = %d, want 1 (startup liveness window expired)", got)
	}
}

func TestRestartedControllerRebuildsSharesFromReports(t *testing.T) {
	clk := newFakeClock()
	cfg := controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          time.Second,
		KDirective:            10,
		ShareFloor:            0.1,
		DirectiveTTLIntervals: 3,
		EWMAIntervals:         3,
	}
	first := controller.New(cfg, controller.Options{Clock: clk})
	clk.Advance(time.Second)
	exchangeHotKeys(t, first, "a", hotKey("sustained", "key-1", 90, 0))
	respB := exchangeHotKeys(t, first, "b", hotKey("sustained", "key-1", 10, 0))
	// Re-exchange a after b is live so both directives reflect the same N and
	// per-instance demand.
	respA := exchangeHotKeys(t, first, "a", hotKey("sustained", "key-1", 90, 0))
	beforeA := directiveShare(t, respA, "key-1")
	beforeB := directiveShare(t, respB, "key-1")
	if !approxEqual(beforeA, 0.9, 1e-9) || !approxEqual(beforeB, 0.1, 1e-9) {
		t.Fatalf("pre-restart shares = a:%v b:%v, want 0.9/0.1", beforeA, beforeB)
	}

	// Restart: a new controller with no state. Instances keep reporting each
	// sync interval and the shares are rebuilt from their reports.
	restarted := controller.New(cfg, controller.Options{Clock: clk})
	for interval := 0; interval < 3; interval++ {
		clk.Advance(time.Second)
		exchangeHotKeys(t, restarted, "a", hotKey("sustained", "key-1", 90, 0))
		respB = exchangeHotKeys(t, restarted, "b", hotKey("sustained", "key-1", 10, 0))
		getShare, ok := findDirectiveShare(respB, "key-1")
		if !ok {
			t.Fatalf("no rebuilt directive after %d interval(s)", interval+1)
		}
		if !approxEqual(getShare, beforeB, 0.01) {
			t.Fatalf("rebuilt b share after %d interval(s) = %v, want ~%v", interval+1, getShare, beforeB)
		}
	}
	respA = exchangeHotKeys(t, restarted, "a", hotKey("sustained", "key-1", 90, 0))
	afterA := directiveShare(t, respA, "key-1")
	afterB := directiveShare(t, respB, "key-1")
	if !approxEqual(afterA, 0.9, 0.01) || !approxEqual(afterB, 0.1, 0.01) {
		t.Fatalf("rebuilt shares = a:%v b:%v, want ~0.9/0.1", afterA, afterB)
	}
	if sum := afterA + afterB; !approxEqual(sum, 1, 1e-9) {
		t.Fatalf("rebuilt shares sum = %v, want 1", sum)
	}
}

func TestReloadModeOffSkipsDemandComputation(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeOff,
		SyncInterval: time.Second,
	}, controller.Options{Clock: clk})
	exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0))

	svc.Reload(controller.Config{Mode: controller.ModeApply})
	// Demand reported while off was never recorded, so an empty report from
	// another instance yields no directives for it.
	if resp := exchangeHotKeys(t, svc, "b"); len(resp.GetDirectives()) != 0 {
		t.Fatalf("directives after leaving off = %+v, want none", resp.GetDirectives())
	}
	// Fresh reports in apply mode are computed again.
	if resp := exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0)); len(resp.GetDirectives()) != 1 {
		t.Fatalf("directives after fresh apply report = %+v, want one", resp.GetDirectives())
	}
}
