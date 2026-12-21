package controller_test

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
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

	exchange := func(instanceID string, keys ...*controlpb.HotKeyUsage) *controlpb.ExchangeResponse {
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

	key := hotKey("sustained", "key-1", 100, 0)
	if resp := exchange("a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("off-mode directives = %d, want none", len(resp.GetDirectives()))
	}

	// Reloading off -> observe computes and logs shares but sends no
	// directives.
	writeControllerConfig(t, path, "mode: observe\ntoken: shared-secret\nsync_interval: 1s\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile observe failed; logs=%s", logs.String())
	}
	if resp := exchange("a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("observe-mode directives = %d, want none", len(resp.GetDirectives()))
	}
	if !strings.Contains(logs.String(), "computed refill share") {
		t.Fatalf("observe logs = %q, want computed share", logs.String())
	}

	// Reloading observe -> apply sends directives for computed shares.
	writeControllerConfig(t, path, "mode: apply\ntoken: shared-secret\nsync_interval: 1s\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile apply failed; logs=%s", logs.String())
	}
	resp := exchange("a", key)
	if len(resp.GetDirectives()) != 1 || resp.GetDirectives()[0].GetShare() != 1 {
		t.Fatalf("apply-mode directives = %+v, want one directive with share 1", resp.GetDirectives())
	}

	// An invalid reload is rejected and the last good mode stays active.
	writeControllerConfig(t, path, "mode: unsafe\ntoken: shared-secret\n")
	if controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile accepted invalid mode; logs=%s", logs.String())
	}
	if resp := exchange("a", key); len(resp.GetDirectives()) != 1 {
		t.Fatalf("directives after invalid reload = %d, want 1", len(resp.GetDirectives()))
	}

	// Reloading back to off skips share computation again.
	writeControllerConfig(t, path, "mode: off\n")
	if !controller.ReloadFromFile(path, svc, logger) {
		t.Fatalf("ReloadFromFile off failed; logs=%s", logs.String())
	}
	if resp := exchange("a", key); len(resp.GetDirectives()) != 0 {
		t.Fatalf("off-mode directives after reload = %d, want none", len(resp.GetDirectives()))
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
		if getShare := directiveShareOrZero(respB, "key-1"); getShare > 0 {
			if !approxEqual(getShare, beforeB, 0.01) {
				t.Fatalf("rebuilt b share after %d interval(s) = %v, want ~%v", interval+1, getShare, beforeB)
			}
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

func directiveShareOrZero(resp *controlpb.ExchangeResponse, keyToken string) float64 {
	for _, directive := range resp.GetDirectives() {
		if directive.GetKeyToken() == keyToken {
			return directive.GetShare()
		}
	}
	return 0
}

func TestReloadModeOffSkipsDemandComputation(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeOff,
		SyncInterval: time.Second,
	}, controller.Options{Clock: clk})
	exchangeHotKeys(t, svc, "a", hotKey("sustained", "key-1", 100, 0))

	svc.Reload(controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          time.Second,
		KDirective:            controller.DefaultKDirective,
		ShareFloor:            controller.DefaultShareFloorFraction,
		DirectiveTTLIntervals: controller.DefaultDirectiveTTLIntervals,
		EWMAIntervals:         controller.DefaultEWMAIntervals,
	})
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
