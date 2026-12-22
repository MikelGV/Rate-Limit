package controller_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
)

func TestControllerReportingInstancesMetricTracksLiveness(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "secret",
	}, controller.Options{Clock: clk})
	ctx := context.Background()

	for _, id := range []string{"gateway-a", "gateway-b"} {
		if _, err := svc.Exchange(ctx, &controlpb.ExchangeRequest{InstanceId: id}); err != nil {
			t.Fatalf("Exchange(%q) returned error: %v", id, err)
		}
	}
	if got := svc.ReportingInstances(); got != 2 {
		t.Fatalf("ReportingInstances() = %d, want 2", got)
	}
	metrics := svc.Metrics()
	if !strings.Contains(metrics, "# TYPE ratelimit_controller_instances_reporting gauge") ||
		!strings.Contains(metrics, "ratelimit_controller_instances_reporting 2") {
		t.Fatalf("controller metrics = %q, want reporting instances gauge of 2", metrics)
	}

	// Both instances become stale after the three-interval liveness window.
	clk.Advance(4 * time.Second)
	if got := svc.ReportingInstances(); got != 0 {
		t.Fatalf("ReportingInstances() after expiry = %d, want 0", got)
	}
	if metrics := svc.Metrics(); !strings.Contains(metrics, "ratelimit_controller_instances_reporting 0") {
		t.Fatalf("controller metrics after expiry = %q, want gauge 0", metrics)
	}

	rec := httptest.NewRecorder()
	svc.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics handler status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Fatalf("metrics Content-Type = %q, want text/plain", got)
	}
	if !strings.Contains(rec.Body.String(), "ratelimit_controller_instances_reporting 0") {
		t.Fatalf("metrics handler body = %q", rec.Body.String())
	}
}
